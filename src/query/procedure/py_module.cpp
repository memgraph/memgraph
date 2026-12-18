// Copyright 2026 Memgraph Ltd.
//
// Use of this software is governed by the Business Source License
// included in the file licenses/BSL.txt; by using this file, you agree to be bound by the terms of the Business Source
// License, and you may not use this file except in compliance with the Business Source License.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0, included in the file
// licenses/APL.txt.

#include "query/procedure/py_module.hpp"

#include <array>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "mg_procedure.h"
#include "query/exceptions.hpp"
#include "query/procedure/mg_procedure_helpers.hpp"
#include "query/procedure/mg_procedure_impl.hpp"
#include "spdlog/spdlog.h"
#include "storage/v2/point.hpp"
#include "storage/v2/storage_mode.hpp"
#include "utils/concepts.hpp"
#include "utils/on_scope_exit.hpp"

namespace memgraph::query::procedure {

namespace {

// =========================================================================
// Python datetime: stable-ABI shims
//
// The `PyDateTime_*` C macros and the `<datetime.h>` capsule are NOT in the
// Python stable ABI. We cache strong references to the `datetime` module's
// classes once at module init and route every type-check, accessor, and
// constructor call through the Python-level API. This is slower per call
// than the macros, but is the only way to keep the binary version-portable.
//
// All globals here are initialised by `InitDateTimeRefs()` from
// `PyInitMgpModule`, while the GIL is held and there are no other Python
// threads running, so plain pointers are safe.
// =========================================================================
PyObject *g_dt_date = nullptr;       // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *g_dt_time = nullptr;       // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *g_dt_datetime = nullptr;   // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *g_dt_timedelta = nullptr;  // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *g_dt_timezone = nullptr;   // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)

bool InitDateTimeRefs() {
  if (g_dt_date != nullptr) return true;
  const py::Object module(PyImport_ImportModule("datetime"));
  if (!module) return false;
  // Fetch into owned locals first. If any lookup fails, the py::Object
  // destructors release the ones that succeeded (no leak) and the globals stay
  // null — so the `g_dt_date` guard above keeps reflecting "not initialised" and
  // the function remains safely re-callable. We only publish to the globals once
  // every lookup has succeeded (all-or-nothing), so callers can never observe a
  // partially-initialised state.
  py::Object date(PyObject_GetAttrString(module.Ptr(), "date"));
  py::Object time(PyObject_GetAttrString(module.Ptr(), "time"));
  py::Object datetime(PyObject_GetAttrString(module.Ptr(), "datetime"));
  py::Object timedelta(PyObject_GetAttrString(module.Ptr(), "timedelta"));
  py::Object timezone(PyObject_GetAttrString(module.Ptr(), "timezone"));
  if (!date || !time || !datetime || !timedelta || !timezone) return false;
  g_dt_date = date.Steal();
  g_dt_time = time.Steal();
  g_dt_datetime = datetime.Steal();
  g_dt_timedelta = timedelta.Steal();
  g_dt_timezone = timezone.Steal();
  return true;
}

// Type-check helpers replacing the `PyDate_CheckExact` etc. C macros.
bool IsDateExact(PyObject *o) { return Py_TYPE(o) == reinterpret_cast<PyTypeObject *>(g_dt_date); }

bool IsTimeExact(PyObject *o) { return Py_TYPE(o) == reinterpret_cast<PyTypeObject *>(g_dt_time); }

bool IsDateTimeExact(PyObject *o) { return Py_TYPE(o) == reinterpret_cast<PyTypeObject *>(g_dt_datetime); }

bool IsDeltaExact(PyObject *o) { return Py_TYPE(o) == reinterpret_cast<PyTypeObject *>(g_dt_timedelta); }

// Read an integer attribute (`obj.<name>`) and return it as `int`. On failure
// the Python error indicator is set and the return is 0; callers must check
// `PyErr_Occurred()` if they care.
int GetIntAttr(PyObject *obj, const char *name) {
  const py::Object v(PyObject_GetAttrString(obj, name));
  if (!v) return 0;
  const long n = PyLong_AsLong(v.Ptr());
  return static_cast<int>(n);
}

// Get the borrowed `tzinfo` attribute for a `datetime`/`time` object. Returns
// nullptr if the object has no tzinfo or tzinfo is None. This replaces the
// pre-3.10 internal shim that used to read the struct member directly.
//
// The returned reference is owned by the caller (i.e. caller must `Py_DECREF`
// or wrap in `py::Object`). Returns nullptr both on "no tzinfo / tzinfo is
// None" and on error; callers that need to distinguish must check
// `PyErr_Occurred()`.
PyObject *GetTzInfo(PyObject *obj) {
  PyObject *tzinfo = PyObject_GetAttrString(obj, "tzinfo");
  if (!tzinfo) {
    PyErr_Clear();
    return nullptr;
  }
  if (tzinfo == Py_None) {
    Py_DECREF(tzinfo);
    return nullptr;
  }
  return tzinfo;
}

// Replacement for `Py_TYPE(self)->tp_free(self)` plus the obligatory
// heap-type `Py_DECREF(Py_TYPE(self))`. Must be the last thing a `dealloc`
// callback does — `self` is invalid after this call.
void HeapTypeFree(PyObject *self) {
  PyTypeObject *tp = Py_TYPE(self);
  auto free_fn = reinterpret_cast<freefunc>(PyType_GetSlot(tp, Py_tp_free));
  free_fn(self);
  Py_DECREF(tp);
}

// Allocate an instance of one of our heap types. The counterpart to the
// type-refcount handling on teardown (`HeapTypeFree`, or the default
// `subtype_dealloc` for types without a custom one): a heap-type instance owns
// a strong reference to its type, so destruction always does `Py_DECREF(type)`.
//
// We must NOT use `PyObject_New` here: it only increments a heap type's
// refcount (via `_PyObject_Init`) on Python >= 3.12. Because the binary is
// built once (against one Python) but must run against any libpython >= the
// abi3 floor, a binary built on 3.12 would, when run against a 3.10/3.11
// libpython, never take that incref while teardown still decrements — the
// type's refcount underflows, the type object is freed mid-run, and the
// resulting heap corruption shows up as unrelated fatal errors (e.g.
// "none_dealloc: deallocating None"). `PyType_GenericAlloc` increments the
// heap type's refcount exactly once on every supported version, keeping
// creation and destruction balanced. It also zero-initialises the instance,
// which our call sites overwrite immediately.
template <class T>
T *MakeHeapInstance(PyTypeObject *type) {
  return reinterpret_cast<T *>(PyType_GenericAlloc(type, 0));
}

// Set this as a __reduce__ special method on our types to prevent `pickle` and
// `copy` module operations on our types.
PyObject *DisallowPickleAndCopy(PyObject *self, PyObject *Py_UNUSED(ignored)) {
  const py::Object type_name(PyObject_GetAttrString(reinterpret_cast<PyObject *>(Py_TYPE(self)), "__name__"));
  std::stringstream ss;
  ss << "cannot pickle nor copy '";
  if (type_name) {
    const char *utf8 = PyUnicode_AsUTF8(type_name.Ptr());
    ss << (utf8 ? utf8 : "<unknown>");
  } else {
    PyErr_Clear();
    ss << "<unknown>";
  }
  ss << "' object";
  const auto &msg = ss.str();
  PyErr_SetString(PyExc_TypeError, msg.c_str());
  return nullptr;
}

PyObject *gMgpUnknownError{nullptr};             // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *gMgpUnableToAllocateError{nullptr};    // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *gMgpInsufficientBufferError{nullptr};  // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *gMgpOutOfRangeError{nullptr};          // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *gMgpLogicErrorError{nullptr};          // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *gMgpDeletedObjectError{nullptr};       // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *gMgpInvalidArgumentError{nullptr};     // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *gMgpKeyAlreadyExistsError{nullptr};    // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *gMgpImmutableObjectError{nullptr};     // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *gMgpValueConversionError{nullptr};     // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *gMgpSerializationError{nullptr};       // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *gMgpAuthorizationError{nullptr};       // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
PyObject *gMgNotYetImplementedError{nullptr};    // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)

constexpr auto kMicrosecondsInMillisecond{1000};
constexpr auto kMicrosecondsInSecond{1'000'000};

// Returns true if an exception is raised.
//
// Threading: the gMgp* globals are written once in PyInitMgpModule, which runs
// on the main thread during Py_InitializeEx (via PyImport_AppendInittab) before
// any worker threads are spawned.  All subsequent accesses are read-only, so no
// synchronisation is needed beyond the thread-creation happens-before fence.
bool RaiseExceptionFromErrorCode(const mgp_error error) {
  MG_ASSERT(gMgpUnknownError != nullptr, "RaiseExceptionFromErrorCode called before _mgp module was initialised");
  switch (error) {
    case mgp_error::MGP_ERROR_NO_ERROR:
      return false;
    case mgp_error::MGP_ERROR_UNKNOWN_ERROR: {
      PyErr_SetString(gMgpUnknownError, "Unknown error happened.");
      return true;
    }
    case mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE: {
      PyErr_SetString(gMgpUnableToAllocateError, "Unable to allocate memory.");
      return true;
    }
    case mgp_error::MGP_ERROR_INSUFFICIENT_BUFFER: {
      PyErr_SetString(gMgpInsufficientBufferError, "Insufficient buffer.");
      return true;
    }
    case mgp_error::MGP_ERROR_OUT_OF_RANGE: {
      PyErr_SetString(gMgpOutOfRangeError, "Out of range.");
      return true;
    }
    case mgp_error::MGP_ERROR_LOGIC_ERROR: {
      PyErr_SetString(gMgpLogicErrorError, "Logic error.");
      return true;
    }
    case mgp_error::MGP_ERROR_DELETED_OBJECT: {
      PyErr_SetString(gMgpDeletedObjectError, "Accessing deleted object.");
      return true;
    }
    case mgp_error::MGP_ERROR_INVALID_ARGUMENT: {
      PyErr_SetString(gMgpInvalidArgumentError, "Invalid argument.");
      return true;
    }
    case mgp_error::MGP_ERROR_KEY_ALREADY_EXISTS: {
      PyErr_SetString(gMgpKeyAlreadyExistsError, "Key already exists.");
      return true;
    }
    case mgp_error::MGP_ERROR_IMMUTABLE_OBJECT: {
      PyErr_SetString(gMgpImmutableObjectError, "Cannot modify immutable object.");
      return true;
    }
    case mgp_error::MGP_ERROR_VALUE_CONVERSION: {
      PyErr_SetString(gMgpValueConversionError, "Value conversion failed.");
      return true;
    }
    case mgp_error::MGP_ERROR_SERIALIZATION_ERROR: {
      PyErr_SetString(gMgpSerializationError, "Operation cannot be serialized.");
      return true;
    }
    case mgp_error::MGP_ERROR_AUTHORIZATION_ERROR: {
      PyErr_SetString(gMgpAuthorizationError, "Authorization Error. Permission Denied.");
      return true;
    }
    case mgp_error::MGP_ERROR_NOT_YET_IMPLEMENTED: {
      PyErr_SetString(gMgNotYetImplementedError, "Not Yet Implemented Error.");
      return true;
    }
  }
}

mgp_value *PyObjectToMgpValueWithPythonExceptions(PyObject *py_value, mgp_memory *memory) noexcept {
  try {
    return PyObjectToMgpValue(py_value, memory);
  } catch (const std::bad_alloc &e) {
    PyErr_SetString(PyExc_MemoryError, e.what());
    return nullptr;
  } catch (const std::overflow_error &e) {
    PyErr_SetString(PyExc_OverflowError, e.what());
    return nullptr;
  } catch (const std::invalid_argument &e) {
    PyErr_SetString(PyExc_ValueError, e.what());
    return nullptr;
  } catch (const std::exception &e) {
    PyErr_SetString(PyExc_RuntimeError, e.what());
    return nullptr;
  } catch (...) {
    PyErr_SetString(PyExc_RuntimeError, "Unknown error happened");
    return nullptr;
  }
}
}  // namespace

// Definitions of types wrapping C API types
//
// These should all be in the private `_mgp` Python module, which will be used
// by the `mgp` to implement the user friendly Python API.

// Wraps mgp_graph in a PyObject.
//
// Executing a `CALL python_module.procedure(...)` in openCypher should
// instantiate exactly 1 mgp_graph instance. We will rely on this assumption in
// order to test for validity of usage. The idea is to clear the `graph` to
// `nullptr` after the execution completes. If a user stored a reference to
// `_mgp.Graph` in their global Python state, then we are no longer working with
// a valid graph so `nullptr` will catch this. `_mgp.Graph` provides `is_valid`
// method for checking this by our higher level API in `mgp` module. Python only
// does shallow copies by default, and we do not provide deep copy of
// `_mgp.Graph`, so this validity concept should work fine.
//
// clang-format off
struct PyGraph {
  PyObject_HEAD
  mgp_graph *graph;
  mgp_memory *memory;
};

// clang-format on

// clang-format off
struct PyVerticesIterator {
  PyObject_HEAD
  mgp_vertices_iterator *it;
  PyGraph *py_graph;
};

// clang-format on

PyObject *MakePyVertex(mgp_vertex &vertex, PyGraph *py_graph);

void PyVerticesIteratorDealloc(PyVerticesIterator *self) {
  MG_ASSERT(self->it);
  MG_ASSERT(self->py_graph);
  // Avoid invoking `mgp_vertices_iterator_destroy` if we are not in valid
  // execution context. The query execution should free all memory used during
  // execution, so we may cause a double free issue.
  if (self->py_graph->graph) mgp_vertices_iterator_destroy(self->it);
  Py_DECREF(self->py_graph);
  HeapTypeFree(reinterpret_cast<PyObject *>(self));
}

PyObject *PyVerticesIteratorGet(PyVerticesIterator *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->it);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  mgp_vertex *vertex{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_vertices_iterator_get(self->it, &vertex))) {
    return nullptr;
  }
  if (vertex == nullptr) {
    Py_INCREF(Py_None);
    return Py_None;
  }
  return MakePyVertex(*vertex, self->py_graph);
}

PyObject *PyVerticesIteratorNext(PyVerticesIterator *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->it);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  mgp_vertex *vertex{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_vertices_iterator_next(self->it, &vertex))) {
    return nullptr;
  }
  if (vertex == nullptr) {
    Py_INCREF(Py_None);
    return Py_None;
  }
  return MakePyVertex(*vertex, self->py_graph);
}

static PyMethodDef PyVerticesIteratorMethods[] = {
    {"__reduce__", reinterpret_cast<PyCFunction>(DisallowPickleAndCopy), METH_NOARGS, "__reduce__ is not supported"},
    {"get",
     reinterpret_cast<PyCFunction>(PyVerticesIteratorGet),
     METH_NOARGS,
     "Get the current vertex pointed to by the iterator or return None."},
    {"next",
     reinterpret_cast<PyCFunction>(PyVerticesIteratorNext),
     METH_NOARGS,
     "Advance the iterator to the next vertex and return it."},
    {nullptr, {}, {}, {}},
};

// NOLINTNEXTLINE(modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyVerticesIteratorType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Wraps struct mgp_vertices_iterator.")},
    {Py_tp_dealloc, reinterpret_cast<void *>(PyVerticesIteratorDealloc)},
    {Py_tp_methods, PyVerticesIteratorMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(misc-use-anonymous-namespace)
static PyType_Spec PyVerticesIteratorType_spec = {
    "_mgp.VerticesIterator",
    sizeof(PyVerticesIterator),
    0,
    Py_TPFLAGS_DEFAULT,
    PyVerticesIteratorType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyVerticesIteratorType = nullptr;

// clang-format off
struct PyEdgesIterator {
  PyObject_HEAD
  mgp_edges_iterator *it;
  PyGraph *py_graph;
};

// clang-format on

PyObject *MakePyEdge(mgp_edge &edge, PyGraph *py_graph);

void PyEdgesIteratorDealloc(PyEdgesIterator *self) {
  MG_ASSERT(self->it);
  MG_ASSERT(self->py_graph);
  // Avoid invoking `mgp_edges_iterator_destroy` if we are not in valid
  // execution context. The query execution should free all memory used during
  // execution, so we may cause a double free issue.
  if (self->py_graph->graph) mgp_edges_iterator_destroy(self->it);
  Py_DECREF(self->py_graph);
  HeapTypeFree(reinterpret_cast<PyObject *>(self));
}

PyObject *PyEdgesIteratorGet(PyEdgesIterator *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->it);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  mgp_edge *edge{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_edges_iterator_get(self->it, &edge))) {
    return nullptr;
  }
  if (edge == nullptr) {
    Py_INCREF(Py_None);
    return Py_None;
  }
  return MakePyEdge(*edge, self->py_graph);
}

PyObject *PyEdgesIteratorNext(PyEdgesIterator *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->it);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  mgp_edge *edge{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_edges_iterator_next(self->it, &edge))) {
    return nullptr;
  }
  if (edge == nullptr) {
    Py_INCREF(Py_None);
    return Py_None;
  }
  return MakePyEdge(*edge, self->py_graph);
}

static PyMethodDef PyEdgesIteratorMethods[] = {
    {"__reduce__", reinterpret_cast<PyCFunction>(DisallowPickleAndCopy), METH_NOARGS, "__reduce__ is not supported"},
    {"get",
     reinterpret_cast<PyCFunction>(PyEdgesIteratorGet),
     METH_NOARGS,
     "Get the current edge pointed to by the iterator or return None."},
    {"next",
     reinterpret_cast<PyCFunction>(PyEdgesIteratorNext),
     METH_NOARGS,
     "Advance the iterator to the next edge and return it."},
    {nullptr, {}, {}, {}},
};

// NOLINTNEXTLINE(modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyEdgesIteratorType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Wraps struct mgp_edges_iterator.")},
    {Py_tp_dealloc, reinterpret_cast<void *>(PyEdgesIteratorDealloc)},
    {Py_tp_methods, PyEdgesIteratorMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(misc-use-anonymous-namespace)
static PyType_Spec PyEdgesIteratorType_spec = {
    "_mgp.EdgesIterator",
    sizeof(PyEdgesIterator),
    0,
    Py_TPFLAGS_DEFAULT,
    PyEdgesIteratorType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyEdgesIteratorType = nullptr;

PyObject *PyGraphInvalidate(PyGraph *self, PyObject *Py_UNUSED(ignored)) {
  self->graph = nullptr;
  self->memory = nullptr;
  Py_RETURN_NONE;
}

bool PyGraphIsValidImpl(PyGraph &self) { return self.graph != nullptr; }

PyObject *PyGraphIsValid(PyGraph *self, PyObject *Py_UNUSED(ignored)) {
  return PyBool_FromLong(PyGraphIsValidImpl(*self));
}

PyObject *PyGraphIsMutable(PyGraph *self, PyObject *Py_UNUSED(ignored)) {
  return PyBool_FromLong(CallBool(mgp_graph_is_mutable, self->graph));
}

namespace {
PyObject *PyGraphGetStartTimestamp(PyGraph *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(PyGraphIsValidImpl(*self));
  int64_t start_ts{0};
  if (RaiseExceptionFromErrorCode(mgp_graph_get_start_timestamp(self->graph, &start_ts))) {
    return nullptr;
  }
  return PyLong_FromLongLong(start_ts);
}
}  // namespace

PyObject *MakePyVertexWithoutCopy(mgp_vertex &vertex, PyGraph *py_graph);

PyObject *PyGraphGetVertexById(PyGraph *self, PyObject *args) {
  MG_ASSERT(PyGraphIsValidImpl(*self));
  MG_ASSERT(self->memory);
  static_assert(std::is_same_v<int64_t, long>);
  int64_t id = 0;
  if (!PyArg_ParseTuple(args, "l", &id)) return nullptr;
  mgp_vertex *vertex{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_graph_get_vertex_by_id(self->graph, mgp_vertex_id{id}, self->memory, &vertex))) {
    return nullptr;
  }
  if (!vertex) {
    PyErr_SetString(PyExc_IndexError, "Unable to find the vertex with given ID.");
    return nullptr;
  }
  auto *py_vertex = MakePyVertexWithoutCopy(*vertex, self);
  if (!py_vertex) mgp_vertex_destroy(vertex);
  return py_vertex;
}

PyObject *PyGraphCreateVertex(PyGraph *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(PyGraphIsValidImpl(*self));
  MG_ASSERT(self->memory);
  MgpUniquePtr<mgp_vertex> new_vertex{nullptr, mgp_vertex_destroy};
  if (RaiseExceptionFromErrorCode(CreateMgpObject(new_vertex, mgp_graph_create_vertex, self->graph, self->memory))) {
    return nullptr;
  }
  auto *py_vertex = MakePyVertexWithoutCopy(*new_vertex, self);
  if (py_vertex != nullptr) {
    static_cast<void>(new_vertex.release());
  }
  return py_vertex;
}

PyObject *PyGraphCreateEdge(PyGraph *self, PyObject *args);

PyObject *PyGraphDeleteVertex(PyGraph *self, PyObject *args);

PyObject *PyGraphDetachDeleteVertex(PyGraph *self, PyObject *args);

PyObject *PyGraphDeleteEdge(PyGraph *self, PyObject *args);

PyObject *PyGraphIterVertices(PyGraph *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(PyGraphIsValidImpl(*self));
  MG_ASSERT(self->memory);
  mgp_vertices_iterator *vertices_it{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_graph_iter_vertices(self->graph, self->memory, &vertices_it))) {
    return nullptr;
  }
  auto *py_vertices_it = MakeHeapInstance<PyVerticesIterator>(PyVerticesIteratorType);
  if (!py_vertices_it) {
    mgp_vertices_iterator_destroy(vertices_it);
    return nullptr;
  }
  py_vertices_it->it = vertices_it;
  Py_INCREF(self);
  py_vertices_it->py_graph = self;
  return reinterpret_cast<PyObject *>(py_vertices_it);
}

PyObject *PyGraphMustAbort(PyGraph *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(PyGraphIsValidImpl(*self));
  return PyBool_FromLong(mgp_must_abort(self->graph));
}

namespace {
PyObject *PyGraphHasPrivilege(PyGraph *self, PyObject *args) {
  MG_ASSERT(PyGraphIsValidImpl(*self));
  const char *privilege = nullptr;
  if (!PyArg_ParseTuple(args, "s", &privilege)) return nullptr;
  int has_privilege{0};
  if (RaiseExceptionFromErrorCode(mgp_has_privilege(self->graph, privilege, &has_privilege))) {
    return nullptr;
  }
  return PyBool_FromLong(has_privilege);
}
}  // namespace

static PyMethodDef PyGraphMethods[] = {
    {"__reduce__", reinterpret_cast<PyCFunction>(DisallowPickleAndCopy), METH_NOARGS, "__reduce__ is not supported"},
    {"invalidate",
     reinterpret_cast<PyCFunction>(PyGraphInvalidate),
     METH_NOARGS,
     "Invalidate the Graph context thus preventing the Graph from being used."},
    {"is_valid",
     reinterpret_cast<PyCFunction>(PyGraphIsValid),
     METH_NOARGS,
     "Return True if Graph is in valid context and may be used."},
    {"is_mutable",
     reinterpret_cast<PyCFunction>(PyGraphIsMutable),
     METH_NOARGS,
     "Return True if Graph is mutable and can be used to modify vertices and edges."},
    {"get_start_timestamp",
     reinterpret_cast<PyCFunction>(PyGraphGetStartTimestamp),
     METH_NOARGS,
     "Return a stable per-query identifier (the start_timestamp of the original transaction)."},
    {"get_vertex_by_id",
     reinterpret_cast<PyCFunction>(PyGraphGetVertexById),
     METH_VARARGS,
     "Get the vertex or raise IndexError."},
    {"create_vertex", reinterpret_cast<PyCFunction>(PyGraphCreateVertex), METH_NOARGS, "Create a vertex."},
    {"create_edge", reinterpret_cast<PyCFunction>(PyGraphCreateEdge), METH_VARARGS, "Create an edge."},
    {"delete_vertex", reinterpret_cast<PyCFunction>(PyGraphDeleteVertex), METH_VARARGS, "Delete a vertex."},
    {"detach_delete_vertex",
     reinterpret_cast<PyCFunction>(PyGraphDetachDeleteVertex),
     METH_VARARGS,
     "Delete a vertex and all of its edges."},
    {"delete_edge", reinterpret_cast<PyCFunction>(PyGraphDeleteEdge), METH_VARARGS, "Delete an edge."},
    {"iter_vertices", reinterpret_cast<PyCFunction>(PyGraphIterVertices), METH_NOARGS, "Return _mgp.VerticesIterator."},
    {"must_abort",
     reinterpret_cast<PyCFunction>(PyGraphMustAbort),
     METH_NOARGS,
     "Check whether the running procedure should abort"},
    {"has_privilege",
     reinterpret_cast<PyCFunction>(PyGraphHasPrivilege),
     METH_VARARGS,
     "Check whether the user running the query holds a privilege."},
    {nullptr, {}, {}, {}},
};

// NOLINTNEXTLINE(modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyGraphType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Wraps struct mgp_graph.")},
    {Py_tp_methods, PyGraphMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(misc-use-anonymous-namespace)
static PyType_Spec PyGraphType_spec = {
    "_mgp.Graph",
    sizeof(PyGraph),
    0,
    Py_TPFLAGS_DEFAULT,
    PyGraphType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyGraphType = nullptr;
// clang-format on

PyObject *MakePyGraph(mgp_graph *graph, mgp_memory *memory) {
  MG_ASSERT(!graph || (graph && memory));
  auto *py_graph = MakeHeapInstance<PyGraph>(PyGraphType);
  if (!py_graph) return nullptr;
  py_graph->graph = graph;
  py_graph->memory = memory;
  return reinterpret_cast<PyObject *>(py_graph);
}

// clang-format off
struct PyCypherType {
  PyObject_HEAD
  mgp_type *type;
};

// clang-format on

// NOLINTNEXTLINE(modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyCypherTypeType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Wraps struct mgp_type.")},
    {0, nullptr},
};

// NOLINTNEXTLINE(misc-use-anonymous-namespace)
static PyType_Spec PyCypherTypeType_spec = {
    "_mgp.Type",
    sizeof(PyCypherType),
    0,
    Py_TPFLAGS_DEFAULT,
    PyCypherTypeType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyCypherTypeType = nullptr;

PyObject *MakePyCypherType(mgp_type *type) {
  MG_ASSERT(type);
  auto *py_type = MakeHeapInstance<PyCypherType>(PyCypherTypeType);
  if (!py_type) return nullptr;
  py_type->type = type;
  return reinterpret_cast<PyObject *>(py_type);
}

// clang-format off
struct PyQueryProc {
  PyObject_HEAD
  mgp_proc *callable;
};

// clang-format on

// clang-format off
struct PyMagicFunc{
  PyObject_HEAD
  mgp_func *callable;
};

// clang-format on

template <typename T>
concept IsCallable = utils::SameAsAnyOf<T, PyQueryProc, PyMagicFunc>;

template <IsCallable TCall>
PyObject *PyCallableAddArg(TCall *self, PyObject *args) {
  MG_ASSERT(self->callable);
  const char *name = nullptr;
  PyCypherType *py_type = nullptr;
  if (!PyArg_ParseTuple(args, "sO!", &name, PyCypherTypeType, &py_type)) return nullptr;
  auto *type = py_type->type;

  if constexpr (std::is_same_v<TCall, PyQueryProc>) {
    if (RaiseExceptionFromErrorCode(mgp_proc_add_arg(self->callable, name, type))) {
      return nullptr;
    }
  } else if constexpr (std::is_same_v<TCall, PyMagicFunc>) {
    if (RaiseExceptionFromErrorCode(mgp_func_add_arg(self->callable, name, type))) {
      return nullptr;
    }
  }

  Py_RETURN_NONE;
}

template <IsCallable TCall>
PyObject *PyCallableAddOptArg(TCall *self, PyObject *args) {
  MG_ASSERT(self->callable);
  const char *name = nullptr;
  PyCypherType *py_type = nullptr;
  PyObject *py_value = nullptr;
  if (!PyArg_ParseTuple(args, "sO!O", &name, PyCypherTypeType, &py_type, &py_value)) return nullptr;
  auto *type = py_type->type;
  mgp_memory memory{self->callable->opt_args.get_allocator().resource()};
  mgp_value *value = PyObjectToMgpValueWithPythonExceptions(py_value, &memory);
  if (value == nullptr) {
    return nullptr;
  }
  if constexpr (std::is_same_v<TCall, PyQueryProc>) {
    if (RaiseExceptionFromErrorCode(mgp_proc_add_opt_arg(self->callable, name, type, value))) {
      mgp_value_destroy(value);
      return nullptr;
    }
  } else if constexpr (std::is_same_v<TCall, PyMagicFunc>) {
    if (RaiseExceptionFromErrorCode(mgp_func_add_opt_arg(self->callable, name, type, value))) {
      mgp_value_destroy(value);
      return nullptr;
    }
  }

  mgp_value_destroy(value);
  Py_RETURN_NONE;
}

PyObject *PyQueryProcAddArg(PyQueryProc *self, PyObject *args) { return PyCallableAddArg(self, args); }

PyObject *PyQueryProcAddOptArg(PyQueryProc *self, PyObject *args) { return PyCallableAddOptArg(self, args); }

PyObject *PyQueryProcAddResult(PyQueryProc *self, PyObject *args) {
  MG_ASSERT(self->callable);
  const char *name = nullptr;
  PyCypherType *py_type = nullptr;
  if (!PyArg_ParseTuple(args, "sO!", &name, PyCypherTypeType, &py_type)) return nullptr;

  auto *type = reinterpret_cast<PyCypherType *>(py_type)->type;
  if (RaiseExceptionFromErrorCode(mgp_proc_add_result(self->callable, name, type))) {
    return nullptr;
  }
  Py_RETURN_NONE;
}

PyObject *PyQueryProcAddDeprecatedResult(PyQueryProc *self, PyObject *args) {
  MG_ASSERT(self->callable);
  const char *name = nullptr;
  PyCypherType *py_type = nullptr;
  if (!PyArg_ParseTuple(args, "sO!", &name, PyCypherTypeType, &py_type)) return nullptr;
  auto *type = reinterpret_cast<PyCypherType *>(py_type)->type;
  if (RaiseExceptionFromErrorCode(mgp_proc_add_deprecated_result(self->callable, name, type))) {
    return nullptr;
  }
  Py_RETURN_NONE;
}

namespace {
PyObject *PyQueryProcAddRequiredPrivilege(PyQueryProc *self, PyObject *args) {
  MG_ASSERT(self->callable);
  const char *privilege = nullptr;
  if (!PyArg_ParseTuple(args, "s", &privilege)) return nullptr;
  if (RaiseExceptionFromErrorCode(mgp_proc_add_required_privilege(self->callable, privilege))) {
    return nullptr;
  }
  Py_RETURN_NONE;
}
}  // namespace

static PyMethodDef PyQueryProcMethods[] = {
    {"__reduce__", reinterpret_cast<PyCFunction>(DisallowPickleAndCopy), METH_NOARGS, "__reduce__ is not supported"},
    {"add_arg",
     reinterpret_cast<PyCFunction>(PyQueryProcAddArg),
     METH_VARARGS,
     "Add a required argument to a procedure."},
    {"add_opt_arg",
     reinterpret_cast<PyCFunction>(PyQueryProcAddOptArg),
     METH_VARARGS,
     "Add an optional argument with a default value to a procedure."},
    {"add_result",
     reinterpret_cast<PyCFunction>(PyQueryProcAddResult),
     METH_VARARGS,
     "Add a result field to a procedure."},
    {"add_deprecated_result",
     reinterpret_cast<PyCFunction>(PyQueryProcAddDeprecatedResult),
     METH_VARARGS,
     "Add a result field to a procedure and mark it as deprecated."},
    {"add_required_privilege",
     reinterpret_cast<PyCFunction>(PyQueryProcAddRequiredPrivilege),
     METH_VARARGS,
     "Require a privilege of whoever calls a procedure."},
    {nullptr, {}, {}, {}},
};

// NOLINTNEXTLINE(modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyQueryProcType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Wraps struct mgp_proc.")},
    {Py_tp_methods, PyQueryProcMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(misc-use-anonymous-namespace)
static PyType_Spec PyQueryProcType_spec = {
    "_mgp.Proc",
    sizeof(PyQueryProc),
    0,
    Py_TPFLAGS_DEFAULT,
    PyQueryProcType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyQueryProcType = nullptr;

PyObject *PyMagicFuncAddArg(PyMagicFunc *self, PyObject *args) { return PyCallableAddArg(self, args); }

PyObject *PyMagicFuncAddOptArg(PyMagicFunc *self, PyObject *args) { return PyCallableAddOptArg(self, args); }

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
static PyMethodDef PyMagicFuncMethods[] = {
    {"__reduce__", reinterpret_cast<PyCFunction>(DisallowPickleAndCopy), METH_NOARGS, "__reduce__ is not supported"},
    {"add_arg",
     reinterpret_cast<PyCFunction>(PyMagicFuncAddArg),
     METH_VARARGS,
     "Add a required argument to a function."},
    {"add_opt_arg",
     reinterpret_cast<PyCFunction>(PyMagicFuncAddOptArg),
     METH_VARARGS,
     "Add an optional argument with a default value to a function."},
    {nullptr, {}, {}, {}},
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyMagicFuncType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Wraps struct mgp_func.")},
    {Py_tp_methods, PyMagicFuncMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyType_Spec PyMagicFuncType_spec = {
    "_mgp.Func",
    sizeof(PyMagicFunc),
    0,
    Py_TPFLAGS_DEFAULT,
    PyMagicFuncType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyMagicFuncType = nullptr;

// clang-format off
struct PyQueryModule {
  PyObject_HEAD
  mgp_module *module;
};

// clang-format on

struct PyMessages {
  PyObject_HEAD;
  mgp_messages *messages;
  mgp_memory *memory;
};

struct PyMessage {
  PyObject_HEAD;
  mgp_message *message;
  const PyMessages *messages;
  mgp_memory *memory;
};

PyObject *PyMessagesIsValid(const PyMessages *self, PyObject *Py_UNUSED(ignored)) {
  return PyBool_FromLong(!!self->messages);
}

PyObject *PyMessageIsValid(PyMessage *self, PyObject *Py_UNUSED(ignored)) {
  return PyMessagesIsValid(self->messages, nullptr);
}

PyObject *PyMessageGetSourceType(PyMessage *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->message);
  MG_ASSERT(self->memory);
  mgp_source_type source_type{mgp_source_type::KAFKA};
  if (RaiseExceptionFromErrorCode(mgp_message_source_type(self->message, &source_type))) {
    return nullptr;
  }
  auto *py_source_type = PyLong_FromLong(static_cast<int64_t>(source_type));
  if (!py_source_type) {
    PyErr_SetString(PyExc_RuntimeError, "Unable to get long from source type");
    return nullptr;
  }
  return py_source_type;
}

PyObject *PyMessageGetPayload(PyMessage *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->message);
  size_t payload_size{0};
  if (RaiseExceptionFromErrorCode(mgp_message_payload_size(self->message, &payload_size))) {
    return nullptr;
  }
  const char *payload{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_message_payload(self->message, &payload))) {
    return nullptr;
  }
  auto *raw_bytes = PyByteArray_FromStringAndSize(payload, payload_size);
  if (!raw_bytes) {
    PyErr_SetString(PyExc_RuntimeError, "Unable to get raw bytes from payload");
    return nullptr;
  }
  return raw_bytes;
}

PyObject *PyMessageGetTopicName(PyMessage *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->message);
  MG_ASSERT(self->memory);
  const char *topic_name{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_message_topic_name(self->message, &topic_name))) {
    return nullptr;
  }
  auto *py_topic_name = PyUnicode_FromString(topic_name);
  if (!py_topic_name) {
    PyErr_SetString(PyExc_RuntimeError, "Unable to get string from topic_name");
    return nullptr;
  }
  return py_topic_name;
}

PyObject *PyMessageGetKey(PyMessage *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->message);
  MG_ASSERT(self->memory);
  size_t key_size{0};
  if (RaiseExceptionFromErrorCode(mgp_message_key_size(self->message, &key_size))) {
    return nullptr;
  }
  const char *key{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_message_key(self->message, &key))) {
    return nullptr;
  }
  auto *raw_bytes = PyByteArray_FromStringAndSize(key, key_size);
  if (!raw_bytes) {
    PyErr_SetString(PyExc_RuntimeError, "Unable to get raw bytes from payload");
    return nullptr;
  }
  return raw_bytes;
}

PyObject *PyMessageGetTimestamp(PyMessage *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->message);
  MG_ASSERT(self->memory);
  int64_t timestamp{0};
  if (RaiseExceptionFromErrorCode(mgp_message_timestamp(self->message, &timestamp))) {
    return nullptr;
  }
  auto *py_int = PyLong_FromUnsignedLong(timestamp);
  if (!py_int) {
    PyErr_SetString(PyExc_IndexError, "Unable to get timestamp.");
    return nullptr;
  }
  return py_int;
}

PyObject *PyMessageGetOffset(PyMessage *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->message);
  MG_ASSERT(self->memory);
  int64_t offset{0};
  if (RaiseExceptionFromErrorCode(mgp_message_offset(self->message, &offset))) {
    return nullptr;
  }
  auto *py_int = PyLong_FromLongLong(offset);
  if (!py_int) {
    PyErr_SetString(PyExc_IndexError, "Unable to get offset");
    return nullptr;
  }
  return py_int;
}

// NOLINTNEXTLINE
static PyMethodDef PyMessageMethods[] = {
    {"__reduce__", reinterpret_cast<PyCFunction>(DisallowPickleAndCopy), METH_NOARGS, "__reduce__ is not supported"},
    {"is_valid",
     reinterpret_cast<PyCFunction>(PyMessageIsValid),
     METH_NOARGS,
     "Return True if messages is in valid context and may be used."},
    {"source_type", reinterpret_cast<PyCFunction>(PyMessageGetSourceType), METH_NOARGS, "Get stream source type."},
    {"payload", reinterpret_cast<PyCFunction>(PyMessageGetPayload), METH_NOARGS, "Get payload"},
    {"topic_name", reinterpret_cast<PyCFunction>(PyMessageGetTopicName), METH_NOARGS, "Get topic name."},
    {"key", reinterpret_cast<PyCFunction>(PyMessageGetKey), METH_NOARGS, "Get message key."},
    {"timestamp", reinterpret_cast<PyCFunction>(PyMessageGetTimestamp), METH_NOARGS, "Get message timestamp."},
    {"offset", reinterpret_cast<PyCFunction>(PyMessageGetOffset), METH_NOARGS, "Get message offset."},
    {nullptr, {}, {}, {}},
};

void PyMessageDealloc(PyMessage *self) {
  MG_ASSERT(self->memory);
  MG_ASSERT(self->message);
  MG_ASSERT(self->messages);
  // NOLINTNEXTLINE
  Py_DECREF(self->messages);
  HeapTypeFree(reinterpret_cast<PyObject *>(self));
}

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyMessageType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Wraps struct mgp_message.")},
    {Py_tp_dealloc, reinterpret_cast<void *>(PyMessageDealloc)},
    {Py_tp_methods, PyMessageMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyType_Spec PyMessageType_spec = {
    "_mgp.Message",
    sizeof(PyMessage),
    0,
    Py_TPFLAGS_DEFAULT,
    PyMessageType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyMessageType = nullptr;

PyObject *PyMessagesInvalidate(PyMessages *self, PyObject *Py_UNUSED(ignored)) {
  self->messages = nullptr;
  self->memory = nullptr;
  Py_RETURN_NONE;
}

PyObject *PyMessagesGetTotalMessages(PyMessages *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->messages);
  MG_ASSERT(self->memory);
  auto size = self->messages->messages.size();
  auto *py_int = PyLong_FromSize_t(size);
  if (!py_int) {
    PyErr_SetString(PyExc_IndexError, "Unable to get total messages count.");
    return nullptr;
  }
  return py_int;
}

PyObject *PyMessagesGetMessageAt(PyMessages *self, PyObject *args) {
  MG_ASSERT(self->messages);
  MG_ASSERT(self->memory);
  int64_t id = 0;
  if (!PyArg_ParseTuple(args, "l", &id)) return nullptr;
  if (id < 0 || id >= self->messages->messages.size()) return nullptr;
  auto *message = &self->messages->messages[id];
  // NOLINTNEXTLINE
  auto *py_message = MakeHeapInstance<PyMessage>(PyMessageType);
  if (!py_message) {
    return nullptr;
  }
  py_message->message = message;
  // NOLINTNEXTLINE
  Py_INCREF(self);
  py_message->messages = self;
  py_message->memory = self->memory;
  if (!message) {
    PyErr_SetString(PyExc_IndexError, "Unable to find the message with given index.");
    return nullptr;
  }
  // NOLINTNEXTLINE
  return reinterpret_cast<PyObject *>(py_message);
}

// NOLINTNEXTLINE
static PyMethodDef PyMessagesMethods[] = {
    {"__reduce__", reinterpret_cast<PyCFunction>(DisallowPickleAndCopy), METH_NOARGS, "__reduce__ is not supported"},
    {"invalidate",
     reinterpret_cast<PyCFunction>(PyMessagesInvalidate),
     METH_NOARGS,
     "Invalidate the messages context thus preventing the messages from being used"},
    {"is_valid",
     reinterpret_cast<PyCFunction>(PyMessagesIsValid),
     METH_NOARGS,
     "Return True if messages is in valid context and may be used."},
    {"total_messages",
     reinterpret_cast<PyCFunction>(PyMessagesGetTotalMessages),
     METH_VARARGS,
     "Get number of messages available"},
    {"message_at",
     reinterpret_cast<PyCFunction>(PyMessagesGetMessageAt),
     METH_VARARGS,
     "Get message at index idx from messages"},
    {nullptr, {}, {}, {}},
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyMessagesType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Wraps struct mgp_messages.")},
    {Py_tp_methods, PyMessagesMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyType_Spec PyMessagesType_spec = {
    "_mgp.Messages",
    sizeof(PyMessages),
    0,
    Py_TPFLAGS_DEFAULT,
    PyMessagesType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyMessagesType = nullptr;

PyObject *MakePyMessages(mgp_messages *msgs, mgp_memory *memory) {
  MG_ASSERT(!msgs || (msgs && memory));
  // NOLINTNEXTLINE
  auto *py_messages = MakeHeapInstance<PyMessages>(PyMessagesType);
  if (!py_messages) return nullptr;
  py_messages->messages = msgs;
  py_messages->memory = memory;
  return reinterpret_cast<PyObject *>(py_messages);
}

namespace {
// Internal helpers that accept a pre-imported `mgp` module to avoid
// re-importing on every recursive value conversion.
py::Object MgpValueToPyObjectImpl(const mgp_value &value, PyGraph *py_graph, PyObject *py_mgp);

py::Object MgpListToPyTupleImpl(mgp_list *list, PyGraph *py_graph, PyObject *py_mgp) {
  MG_ASSERT(list);
  MG_ASSERT(py_graph);
  const auto len = list->elems.size();
  py::Object py_tuple(PyTuple_New(len));
  if (!py_tuple) return nullptr;
  for (size_t i = 0; i < len; ++i) {
    auto elem = MgpValueToPyObjectImpl(list->elems[i], py_graph, py_mgp);
    if (!elem) return nullptr;
    // Note: PyTuple_SetItem (unlike the SET_ITEM macro) returns -1 on error
    // and steals the reference even on failure. Safe to call here because the
    // tuple is fresh and we never set the same index twice.
    PyTuple_SetItem(py_tuple.Ptr(), static_cast<Py_ssize_t>(i), elem.Steal());
  }
  return py_tuple;
}

py::Object MgpListToPyTuple(mgp_list *list, PyGraph *py_graph) {
  MG_ASSERT(list);
  MG_ASSERT(py_graph);
  py::Object const py_mgp(PyImport_ImportModule("mgp"));
  return MgpListToPyTupleImpl(list, py_graph, py_mgp.Ptr());
}

py::Object MgpListToPyTupleFromPyObject(mgp_list *list, PyObject *py_graph) {
  if (Py_TYPE(py_graph) != PyGraphType) {
    PyErr_SetString(PyExc_TypeError, "Expected a _mgp.Graph.");
    return nullptr;
  }
  return MgpListToPyTuple(list, reinterpret_cast<PyGraph *>(py_graph));
}

PyObject *MgpIsEnterpriseValid() {
  if (mgp_is_enterprise_valid()) Py_RETURN_TRUE;
  Py_RETURN_FALSE;
}
}  // namespace

void PyCollectGarbage() {
  // NOTE: No need to call _Py_IsFinalizing(), we ensure
  // Python GC thread is stopped before Py_Finalize() is called
  // in memgraph.cpp
  if (!Py_IsInitialized()) {
    // Calling EnsureGIL will crash the program if this is true.
    return;
  }

  auto gil = py::EnsureGIL();

  py::Object gc(PyImport_ImportModule("gc"));
  if (!gc) {
    LOG_FATAL(py::FetchError().value());
  }

  if (!gc.CallMethod("collect")) {
    LOG_FATAL(py::FetchError().value());
  }
}

void RegisterPyThread() {
  // Pre-register this thread with the Python interpreter by acquiring and
  // releasing the GIL. This creates a Python thread state for this thread,
  // which will be reused in subsequent PyGILState_Ensure() calls.
  //
  // This prevents the "PyGILState_Ensure: Couldn't create thread-state for new thread"
  // error that can occur when many threads simultaneously try to acquire the GIL
  // for the first time during parallel execution.
  if (!Py_IsInitialized()) {
    return;
  }

  auto gil = py::EnsureGIL();
  // Thread state is now cached for this thread - nothing else needed
}

namespace {
struct RecordFieldCache {
  PyObject *key;
  PyObject *val;
  const char *field_name;
  mgp_value *field_val;
};

std::optional<py::ExceptionInfo> InsertField(PyObject *key, PyObject *val, mgp_result_record *record,
                                             const char *field_name, mgp_value *field_val) {
  if (mgp_result_record_insert(record, field_name, field_val) != mgp_error::MGP_ERROR_NO_ERROR) {
    std::stringstream ss;
    ss << "Unable to insert field '" << py::Object::FromBorrow(key) << "' with value: '" << py::Object::FromBorrow(val)
       << "'; did you set the correct field type? Please check if the procedure signature matches the return values.";
    const auto &msg = ss.str();
    PyErr_SetString(PyExc_ValueError, msg.c_str());
    mgp_value_destroy(field_val);
    return py::FetchError();
  }
  mgp_value_destroy(field_val);
  return std::nullopt;
}

void SkipRecord(mgp_value *field_val, std::vector<RecordFieldCache> &current_record_cache) {
  mgp_value_destroy(field_val);
  for (auto &cache_entry : current_record_cache) {
    mgp_value_destroy(cache_entry.field_val);
  }
}

std::optional<py::ExceptionInfo> AddRecordFromPython(mgp_result *result, py::Object py_record, mgp_graph *graph,
                                                     mgp_memory *memory) {
  py::Object py_mgp(PyImport_ImportModule("mgp"));
  if (!py_mgp) return py::FetchError();
  auto record_cls = py_mgp.GetAttr("Record");
  if (!record_cls) return py::FetchError();
  if (!PyObject_IsInstance(py_record.Ptr(), record_cls.Ptr())) {
    std::stringstream ss;
    ss << "Value '" << py_record << "' is not an instance of 'mgp.Record'";
    const auto &msg = ss.str();
    PyErr_SetString(PyExc_TypeError, msg.c_str());
    return py::FetchError();
  }
  py::Object fields(py_record.GetAttr("fields"));
  if (!fields) return py::FetchError();
  if (!PyDict_Check(fields)) {
    PyErr_SetString(PyExc_TypeError, "Expected 'mgp.Record.fields' to be a 'dict'");
    return py::FetchError();
  }
  py::Object items(PyDict_Items(fields.Ptr()));
  if (!items) return py::FetchError();
  mgp_result_record *record{nullptr};
  const auto is_transactional = storage::IsTransactional(graph->storage_mode);
  if (is_transactional) {
    // IN_MEMORY_ANALYTICAL must first verify that the record contains no deleted values
    if (RaiseExceptionFromErrorCode(mgp_result_new_record(result, &record))) {
      return py::FetchError();
    }
  }
  std::vector<RecordFieldCache> current_record_cache{};

  utils::OnScopeExit clear_record_cache{[&current_record_cache] {
    for (auto &record : current_record_cache) {
      mgp_value_destroy(record.field_val);
    }
  }};

  const Py_ssize_t len = PyList_Size(items.Ptr());
  if (len < 0) return py::FetchError();
  for (Py_ssize_t i = 0; i < len; ++i) {
    auto *item = PyList_GetItem(items.Ptr(), i);
    if (!item) return py::FetchError();
    MG_ASSERT(PyTuple_Check(item));
    PyObject *key = PyTuple_GetItem(item, 0);
    if (!key) return py::FetchError();
    if (!PyUnicode_Check(key)) {
      std::stringstream ss;
      ss << "Field name '" << py::Object::FromBorrow(key) << "' is not an instance of 'str'";
      const auto &msg = ss.str();
      PyErr_SetString(PyExc_TypeError, msg.c_str());
      return py::FetchError();
    }
    const char *field_name = PyUnicode_AsUTF8(key);
    if (!field_name) return py::FetchError();
    const py::Object val(py::Object::FromBorrow(PyTuple_GetItem(item, 1)));
    if (!val) return py::FetchError();
    // This memory is one dedicated for mg_procedure.
    mgp_value *field_val = PyObjectToMgpValueWithPythonExceptions(val.Ptr(), memory);
    if (field_val == nullptr) {
      return py::FetchError();
    }

    if (!is_transactional) {
      // If a deleted value is being inserted into a record, skip the whole record
      if (ContainsDeleted(field_val)) {
        SkipRecord(field_val, current_record_cache);
        return std::nullopt;
      }
      current_record_cache.emplace_back(
          RecordFieldCache{.key = key, .val = val.Ptr(), .field_name = field_name, .field_val = field_val});
    } else {
      auto maybe_exc = InsertField(key, val.Ptr(), record, field_name, field_val);
      if (maybe_exc) return maybe_exc;
    }
  }

  if (is_transactional) {
    return std::nullopt;
  }

  // IN_MEMORY_ANALYTICAL only adds a new record after verifying that it contains no deleted values
  if (RaiseExceptionFromErrorCode(mgp_result_new_record(result, &record))) {
    return py::FetchError();
  }
  for (auto &cache_entry : current_record_cache) {
    // move ownership of the value to avoid double free
    // no longer the cache's responsibility to cleanup this value
    // as InsertField will take ownership
    auto *field_val = std::exchange(cache_entry.field_val, nullptr);
    auto maybe_exc = InsertField(cache_entry.key, cache_entry.val, record, cache_entry.field_name, field_val);
    if (maybe_exc) return maybe_exc;
  }

  return std::nullopt;
}

std::optional<py::ExceptionInfo> AddMultipleRecordsFromPython(mgp_result *result, py::Object py_seq, mgp_graph *graph,
                                                              mgp_memory *memory) {
  Py_ssize_t len = PySequence_Size(py_seq.Ptr());
  if (len == -1) return py::FetchError();
  result->rows.reserve(len);
  // This proved to be good enough constant not to lose performance on transformation
  static constexpr auto del_cnt{100'000};
  for (Py_ssize_t i = 0, curr_item = 0; i < len; ++i, ++curr_item) {
    py::Object py_record(PySequence_GetItem(py_seq.Ptr(), curr_item));
    if (!py_record) return py::FetchError();
    auto maybe_exc = AddRecordFromPython(result, py_record, graph, memory);
    if (maybe_exc) return maybe_exc;
    // Once PySequence_DelSlice deletes "transformed" objects, starting index is 0 again.
    if (i && i % del_cnt == 0) {
      PySequence_DelSlice(py_seq.Ptr(), 0, del_cnt);
      curr_item = -1;
    }
  }
  // Clear at the end what left
  PySequence_DelSlice(py_seq.Ptr(), 0, PySequence_Size(py_seq.Ptr()));
  return std::nullopt;
}

std::optional<py::ExceptionInfo> AddMultipleBatchRecordsFromPython(mgp_result *result, py::Object py_seq,
                                                                   mgp_graph *graph, mgp_memory *memory) {
  Py_ssize_t len = PySequence_Size(py_seq.Ptr());
  if (len == -1) return py::FetchError();
  result->rows.reserve(len);
  for (Py_ssize_t i = 0; i < len; ++i) {
    py::Object py_record(PySequence_GetItem(py_seq.Ptr(), i));
    if (!py_record) return py::FetchError();
    auto maybe_exc = AddRecordFromPython(result, py_record, graph, memory);
    if (maybe_exc) return maybe_exc;
  }
  PySequence_DelSlice(py_seq.Ptr(), 0, PySequence_Size(py_seq.Ptr()));
  return std::nullopt;
}

std::function<void()> PyObjectCleanup(py::Object &py_object) {
  return [py_object]() {
    // After making sure all references from our side have been cleared,
    // invalidate the `_mgp.Graph` object. If the user kept a reference to one
    // of our `_mgp` instances then this will prevent them from using those
    // objects (whose internal `mgp_*` pointers are now invalid and would cause
    // a crash).
    //
    // During C++ stack unwinding (e.g., memory limit exceeded), skip cleanup entirely.
    // The query is failing anyway, and calling Python C API during unwinding is risky
    // (Python may have a pending exception that would cause CallMethod to fail).
    if (std::uncaught_exceptions() > 0) {
      return;
    }
    if (!py_object.CallMethod("invalidate")) {
      LOG_FATAL(py::FetchError().value());
    }
  };
}

void CallPythonProcedure(const py::Object &py_cb, mgp_list *args, mgp_graph *graph, mgp_result *result,
                         mgp_memory *memory, bool is_batched) {
  auto gil = py::EnsureGIL();

  auto error_to_msg = [](const std::optional<py::ExceptionInfo> &exc_info) -> std::optional<std::string> {
    if (!exc_info) return std::nullopt;
    // Here we tell the traceback formatter to skip the first line of the
    // traceback because that line will always be our wrapper function in our
    // internal `mgp.py` file. With that line skipped, the user will always
    // get only the relevant traceback that happened in his Python code.
    return py::FormatException(*exc_info, /* skip_first_line = */ true);
  };

  auto call = [&](py::Object py_graph) -> std::optional<py::ExceptionInfo> {
    const py::Object py_args(MgpListToPyTupleFromPyObject(args, py_graph.Ptr()));
    if (!py_args) return py::FetchError();
    auto py_res = py_cb.Call(py_graph, py_args);
    if (!py_res) return py::FetchError();
    if (py_res.Ptr() == Py_None) {
      if (!result->signature.empty()) {
        result->error_msg.emplace(
            "Procedure implementation returned None, but its signature declares result fields. "
            "Did you forget a 'return mgp.Record(...)' statement?");
        return std::nullopt;
      }
      // Void procedure - no records to process.
      return std::nullopt;
    }
    if (PySequence_Check(py_res.Ptr())) {
      if (is_batched) {
        return AddMultipleBatchRecordsFromPython(result, py_res, graph, memory);
      }
      return AddMultipleRecordsFromPython(result, py_res, graph, memory);
    }
    return AddRecordFromPython(result, py_res, graph, memory);
  };

  // It is *VERY IMPORTANT* to note that this code takes great care not to keep
  // any extra references to any `_mgp` instances (except for `_mgp.Graph`), so
  // as not to introduce extra reference counts and prevent their deallocation.
  // In particular, the `ExceptionInfo` object has a `traceback` field that
  // contains references to the Python frames and their arguments, and therefore
  // our `_mgp` instances as well. Within this code we ensure not to keep the
  // `ExceptionInfo` object alive so that no extra reference counts are
  // introduced. We only fetch the error message and immediately destroy the
  // object.
  std::optional<std::string> maybe_msg;
  {
    py::Object py_graph(MakePyGraph(graph, memory));
    utils::OnScopeExit clean_up(PyObjectCleanup(py_graph));
    if (py_graph) {
      maybe_msg = error_to_msg(call(py_graph));
    } else {
      maybe_msg = error_to_msg(py::FetchError());
    }
  }

  if (maybe_msg) {
    static_cast<void>(mgp_result_set_error_msg(result, maybe_msg->c_str()));
  }
}

void CallPythonCleanup(const py::Object &py_cleanup) {
  auto gil = py::EnsureGIL();
  const auto py_res = py_cleanup.Call();
  if (py_res) return;
  // A cleanup runs while the query that started the stream is already finishing, so there is nothing
  // left to report a failure to. The error still has to be taken off the thread: left set, it is
  // found by whichever unrelated Python call runs next, which then fails instead of this one.
  const auto exc_info = py::FetchError();
  spdlog::warn("Ignoring an exception from a query module's cleanup: {}",
               exc_info ? py::FormatException(*exc_info) : std::string{"unknown error"});
}

void CallPythonInitializer(const py::Object &py_initializer, mgp_list *args, mgp_graph *graph, mgp_memory *memory) {
  auto gil = py::EnsureGIL();
  auto error_to_msg = [](const std::optional<py::ExceptionInfo> &exc_info) -> std::optional<std::string> {
    if (!exc_info) return std::nullopt;
    // Here we tell the traceback formatter to skip the first line of the
    // traceback because that line will always be our wrapper function in our
    // internal `mgp.py` file. With that line skipped, the user will always
    // get only the relevant traceback that happened in his Python code.
    return py::FormatException(*exc_info, /* skip_first_line = */ true);
  };

  auto call = [&](py::Object py_graph) -> std::optional<py::ExceptionInfo> {
    const py::Object py_args(MgpListToPyTupleFromPyObject(args, py_graph.Ptr()));
    if (!py_args) return py::FetchError();
    auto py_res = py_initializer.Call(py_graph, py_args);
    if (!py_res) return py::FetchError();
    return std::nullopt;
  };

  std::optional<std::string> maybe_msg;
  {
    py::Object py_graph(MakePyGraph(graph, memory));
    utils::OnScopeExit clean_up_graph(PyObjectCleanup(py_graph));
    if (py_graph) {
      maybe_msg = error_to_msg(call(py_graph));
    } else {
      maybe_msg = error_to_msg(py::FetchError());
    }
  }
  if (maybe_msg) {
    throw QueryRuntimeException(*maybe_msg);
  }
}

void CallPythonTransformation(const py::Object &py_cb, mgp_messages *msgs, mgp_graph *graph, mgp_result *result,
                              mgp_memory *memory) {
  auto gil = py::EnsureGIL();

  auto error_to_msg = [](const std::optional<py::ExceptionInfo> &exc_info) -> std::optional<std::string> {
    if (!exc_info) return std::nullopt;
    // Here we tell the traceback formatter to skip the first line of the
    // traceback because that line will always be our wrapper function in our
    // internal `mgp.py` file. With that line skipped, the user will always
    // get only the relevant traceback that happened in his Python code.
    return py::FormatException(*exc_info, /* skip_first_line = */ true);
  };

  auto call = [&](py::Object py_graph, py::Object py_messages) -> std::optional<py::ExceptionInfo> {
    auto py_res = py_cb.Call(py_graph, py_messages);
    if (!py_res) return py::FetchError();
    if (PySequence_Check(py_res.Ptr())) {
      return AddMultipleRecordsFromPython(result, py_res, graph, memory);
    }
    return AddRecordFromPython(result, py_res, graph, memory);
  };

  // It is *VERY IMPORTANT* to note that this code takes great care not to keep
  // any extra references to any `_mgp` instances (except for `_mgp.Graph`), so
  // as not to introduce extra reference counts and prevent their deallocation.
  // In particular, the `ExceptionInfo` object has a `traceback` field that
  // contains references to the Python frames and their arguments, and therefore
  // our `_mgp` instances as well. Within this code we ensure not to keep the
  // `ExceptionInfo` object alive so that no extra reference counts are
  // introduced. We only fetch the error message and immediately destroy the
  // object.
  std::optional<std::string> maybe_msg;
  {
    py::Object py_graph(MakePyGraph(graph, memory));
    py::Object py_messages(MakePyMessages(msgs, memory));

    utils::OnScopeExit clean_up_graph(PyObjectCleanup(py_graph));
    utils::OnScopeExit clean_up_messages(PyObjectCleanup(py_messages));

    if (py_graph && py_messages) {
      maybe_msg = error_to_msg(call(py_graph, py_messages));
    } else {
      maybe_msg = error_to_msg(py::FetchError());
    }
  }

  if (maybe_msg) {
    static_cast<void>(mgp_result_set_error_msg(result, maybe_msg->c_str()));
  }
}

void CallPythonFunction(const py::Object &py_cb, mgp_list *args, mgp_graph *graph, mgp_func_result *result,
                        mgp_memory *memory) {
  auto gil = py::EnsureGIL();

  auto error_to_msg = [](const std::optional<py::ExceptionInfo> &exc_info) -> std::optional<std::string> {
    if (!exc_info) return std::nullopt;
    // Here we tell the traceback formatter to skip the first line of the
    // traceback because that line will always be our wrapper function in our
    // internal `mgp.py` file. With that line skipped, the user will always
    // get only the relevant traceback that happened in his Python code.
    return py::FormatException(*exc_info, /* skip_first_line = */ true);
  };

  auto call = [&](py::Object py_graph) -> std::expected<mgp_value *, std::optional<py::ExceptionInfo>> {
    const py::Object py_args(MgpListToPyTupleFromPyObject(args, py_graph.Ptr()));
    if (!py_args) return std::unexpected{py::FetchError()};
    const auto is_transactional = storage::IsTransactional(graph->storage_mode);
    auto py_res = py_cb.Call(py_graph, py_args);
    if (!py_res) return std::unexpected{py::FetchError()};
    mgp_value *ret_val = PyObjectToMgpValueWithPythonExceptions(py_res.Ptr(), memory);
    if (!is_transactional && ContainsDeleted(ret_val)) {
      mgp_value_destroy(ret_val);
      mgp_value *null_val{nullptr};
      mgp_error last_error{mgp_error::MGP_ERROR_NO_ERROR};

      last_error = mgp_value_make_null(memory, &null_val);

      if (last_error == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
        throw std::bad_alloc{};
      }
      if (last_error != mgp_error::MGP_ERROR_NO_ERROR) {
        throw std::runtime_error{"Unexpected error while creating mgp_value"};
      }

      return null_val;
    }

    if (ret_val == nullptr) {
      return std::unexpected(py::FetchError());
    }
    return ret_val;
  };

  // It is *VERY IMPORTANT* to note that this code takes great care not to keep
  // any extra references to any `_mgp` instances (except for `_mgp.Graph`), so
  // as not to introduce extra reference counts and prevent their deallocation.
  // In particular, the `ExceptionInfo` object has a `traceback` field that
  // contains references to the Python frames and their arguments, and therefore
  // our `_mgp` instances as well. Within this code we ensure not to keep the
  // `ExceptionInfo` object alive so that no extra reference counts are
  // introduced. We only fetch the error message and immediately destroy the
  // object.
  std::optional<std::string> maybe_msg;
  {
    py::Object py_graph(MakePyGraph(graph, memory));
    utils::OnScopeExit clean_up(PyObjectCleanup(py_graph));
    if (py_graph) {
      auto maybe_result = call(py_graph);
      if (maybe_result) {
        static_cast<void>(mgp_func_result_set_value(result, maybe_result.value(), memory));
        return;
      }
      maybe_msg = error_to_msg(maybe_result.error());
    } else {
      maybe_msg = error_to_msg(py::FetchError());
    }
  }

  if (maybe_msg) {
    static_cast<void>(
        mgp_func_result_set_error_msg(result, maybe_msg->c_str(), memory));  // No error fetching if this fails
  }
}

PyObject *PyQueryModuleAddProcedure(PyQueryModule *self, PyObject *cb, bool is_write_procedure) {
  MG_ASSERT(self->module);
  if (!PyCallable_Check(cb)) {
    PyErr_SetString(PyExc_TypeError, "Expected a callable object.");
    return nullptr;
  }
  auto py_cb = py::Object::FromBorrow(cb);
  py::Object py_name(py_cb.GetAttr("__name__"));
  const auto *name = PyUnicode_AsUTF8(py_name.Ptr());
  if (!name) return nullptr;
  if (!IsValidIdentifierName(name)) {
    PyErr_SetString(PyExc_ValueError, "Procedure name is not a valid identifier");
    return nullptr;
  }
  auto *memory = self->module->procedures.get_allocator().resource();
  mgp_proc proc(name,
                [py_cb](mgp_list *args, mgp_graph *graph, mgp_result *result, mgp_memory *memory) {
                  CallPythonProcedure(py_cb, args, graph, result, memory, false);
                },
                memory,
                {.graph_access = is_write_procedure ? GraphAccess::Write : GraphAccess::Read});
  const auto &[proc_it, did_insert] = self->module->procedures.emplace(name, std::move(proc));
  if (!did_insert) {
    PyErr_SetString(PyExc_ValueError, "Already registered a procedure with the same name.");
    return nullptr;
  }
  auto *py_proc = MakeHeapInstance<PyQueryProc>(PyQueryProcType);
  if (!py_proc) return nullptr;
  py_proc->callable = &proc_it->second;
  return reinterpret_cast<PyObject *>(py_proc);
}

PyObject *PyQueryModuleAddBatchProcedure(PyQueryModule *self, PyObject *args, bool is_write_procedure) {
  MG_ASSERT(self->module);
  PyObject *cb{nullptr};
  PyObject *initializer{nullptr};
  PyObject *cleanup{nullptr};

  if (!PyArg_ParseTuple(args, "OOO", &cb, &initializer, &cleanup)) {
    return nullptr;
  }

  if (!PyCallable_Check(cb)) {
    PyErr_SetString(PyExc_TypeError, "Expected a callable object.");
    return nullptr;
  }
  auto py_cb = py::Object::FromBorrow(cb);
  auto py_initializer = py::Object::FromBorrow(initializer);
  auto py_cleanup = py::Object::FromBorrow(cleanup);
  py::Object py_name(py_cb.GetAttr("__name__"));
  const auto *name = PyUnicode_AsUTF8(py_name.Ptr());
  if (!name) return nullptr;
  if (!IsValidIdentifierName(name)) {
    PyErr_SetString(PyExc_ValueError, "Procedure name is not a valid identifier");
    return nullptr;
  }
  auto *memory = self->module->procedures.get_allocator().resource();
  mgp_proc proc(
      name,
      [py_cb](mgp_list *args, mgp_graph *graph, mgp_result *result, mgp_memory *memory) {
        CallPythonProcedure(py_cb, args, graph, result, memory, true);
      },
      [py_initializer](mgp_list *args, mgp_graph *graph, mgp_memory *memory) {
        CallPythonInitializer(py_initializer, args, graph, memory);
      },
      [py_cleanup] { CallPythonCleanup(py_cleanup); },
      memory,
      {.graph_access = is_write_procedure ? GraphAccess::Write : GraphAccess::Read, .is_batched = true});
  const auto &[proc_it, did_insert] = self->module->procedures.emplace(name, std::move(proc));
  if (!did_insert) {
    PyErr_SetString(PyExc_ValueError, "Already registered a procedure with the same name.");
    return nullptr;
  }
  auto *py_proc = MakeHeapInstance<PyQueryProc>(PyQueryProcType);
  if (!py_proc) return nullptr;
  py_proc->callable = &proc_it->second;
  return reinterpret_cast<PyObject *>(py_proc);
}

}  // namespace

PyObject *PyQueryModuleAddReadProcedure(PyQueryModule *self, PyObject *cb) {
  return PyQueryModuleAddProcedure(self, cb, false);
}

PyObject *PyQueryModuleAddWriteProcedure(PyQueryModule *self, PyObject *cb) {
  return PyQueryModuleAddProcedure(self, cb, true);
}

PyObject *PyQueryModuleAddBatchReadProcedure(PyQueryModule *self, PyObject *args) {
  return PyQueryModuleAddBatchProcedure(self, args, false);
}

PyObject *PyQueryModuleAddBatchWriteProcedure(PyQueryModule *self, PyObject *args) {
  return PyQueryModuleAddBatchProcedure(self, args, true);
}

PyObject *PyQueryModuleAddTransformation(PyQueryModule *self, PyObject *cb) {
  MG_ASSERT(self->module);
  if (!PyCallable_Check(cb)) {
    PyErr_SetString(PyExc_TypeError, "Expected a callable object.");
    return nullptr;
  }
  auto py_cb = py::Object::FromBorrow(cb);
  py::Object py_name(py_cb.GetAttr("__name__"));
  const auto *name = PyUnicode_AsUTF8(py_name.Ptr());
  if (!name) return nullptr;
  if (!IsValidIdentifierName(name)) {
    PyErr_SetString(PyExc_ValueError, "Transformation name is not a valid identifier");
    return nullptr;
  }
  auto *memory = self->module->transformations.get_allocator().resource();
  mgp_trans trans(
      name,
      [py_cb](mgp_messages *msgs, mgp_graph *graph, mgp_result *result, mgp_memory *memory) {
        CallPythonTransformation(py_cb, msgs, graph, result, memory);
      },
      memory);
  const auto [trans_it, did_insert] = self->module->transformations.emplace(name, std::move(trans));
  if (!did_insert) {
    PyErr_SetString(PyExc_ValueError, "Already registered a procedure with the same name.");
    return nullptr;
  }
  Py_RETURN_NONE;
}

PyObject *PyQueryModuleAddFunction(PyQueryModule *self, PyObject *cb) {
  MG_ASSERT(self->module);
  if (!PyCallable_Check(cb)) {
    PyErr_SetString(PyExc_TypeError, "Expected a callable object.");
    return nullptr;
  }
  auto py_cb = py::Object::FromBorrow(cb);
  py::Object py_name(py_cb.GetAttr("__name__"));
  const auto *name = PyUnicode_AsUTF8(py_name.Ptr());
  if (!name) return nullptr;
  if (!IsValidIdentifierName(name)) {
    PyErr_SetString(PyExc_ValueError, "Function name is not a valid identifier");
    return nullptr;
  }
  auto *memory = self->module->functions.get_allocator().resource();
  mgp_func func(
      name,
      [py_cb](mgp_list *args, mgp_func_context *func_ctx, mgp_func_result *result, mgp_memory *memory) {
        auto graph = mgp_graph::NonWritableGraph(*(func_ctx->impl), func_ctx->view);
        graph.user_or_role = func_ctx->user_or_role;
        return CallPythonFunction(py_cb, args, &graph, result, memory);
      },
      memory);
  const auto [func_it, did_insert] = self->module->functions.emplace(name, std::move(func));
  if (!did_insert) {
    PyErr_SetString(PyExc_ValueError, "Already registered a function with the same name.");
    return nullptr;
  }
  auto *py_func = MakeHeapInstance<PyMagicFunc>(PyMagicFuncType);
  if (!py_func) return nullptr;
  py_func->callable = &func_it->second;
  return reinterpret_cast<PyObject *>(py_func);
}

static PyMethodDef PyQueryModuleMethods[] = {
    {"__reduce__", reinterpret_cast<PyCFunction>(DisallowPickleAndCopy), METH_NOARGS, "__reduce__ is not supported"},
    {"add_read_procedure",
     reinterpret_cast<PyCFunction>(PyQueryModuleAddReadProcedure),
     METH_O,
     "Register a read-only procedure with this module."},
    {"add_write_procedure",
     reinterpret_cast<PyCFunction>(PyQueryModuleAddWriteProcedure),
     METH_O,
     "Register a writeable procedure with this module."},
    {"add_batch_read_procedure",
     reinterpret_cast<PyCFunction>(PyQueryModuleAddBatchReadProcedure),
     METH_VARARGS,
     "Register a read-only batch procedure with this module."},
    {"add_batch_write_procedure",
     reinterpret_cast<PyCFunction>(PyQueryModuleAddBatchWriteProcedure),
     METH_VARARGS,
     "Register a writeable batched procedure with this module."},
    {"add_transformation",
     reinterpret_cast<PyCFunction>(PyQueryModuleAddTransformation),
     METH_O,
     "Register a transformation with this module."},
    {"add_function",
     reinterpret_cast<PyCFunction>(PyQueryModuleAddFunction),
     METH_O,
     "Register a function with this module."},
    {nullptr, {}, {}, {}},
};

// NOLINTNEXTLINE(modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyQueryModuleType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Wraps struct mgp_module.")},
    {Py_tp_methods, PyQueryModuleMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(misc-use-anonymous-namespace)
static PyType_Spec PyQueryModuleType_spec = {
    "_mgp.Module",
    sizeof(PyQueryModule),
    0,
    Py_TPFLAGS_DEFAULT,
    PyQueryModuleType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyQueryModuleType = nullptr;

PyObject *MakePyQueryModule(mgp_module *module) {
  MG_ASSERT(module);
  auto *py_query_module = MakeHeapInstance<PyQueryModule>(PyQueryModuleType);
  if (!py_query_module) return nullptr;
  py_query_module->module = module;
  return reinterpret_cast<PyObject *>(py_query_module);
}

PyObject *PyMgpModuleTypeNullable(PyObject *mod, PyObject *obj) {
  if (Py_TYPE(obj) != PyCypherTypeType) {
    PyErr_SetString(PyExc_TypeError, "Expected a _mgp.Type.");
    return nullptr;
  }
  auto *py_type = reinterpret_cast<PyCypherType *>(obj);
  mgp_type *type{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_type_nullable(py_type->type, &type))) {
    return nullptr;
  }
  return MakePyCypherType(type);
}

PyObject *PyMgpModuleTypeList(PyObject *mod, PyObject *obj) {
  if (Py_TYPE(obj) != PyCypherTypeType) {
    PyErr_SetString(PyExc_TypeError, "Expected a _mgp.Type.");
    return nullptr;
  }
  auto *py_type = reinterpret_cast<PyCypherType *>(obj);
  mgp_type *type{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_type_list(py_type->type, &type))) {
    return nullptr;
  }
  return MakePyCypherType(type);
}

// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define DEFINE_PY_MGP_MODULE_TYPE(capital_type, small_type)                                   \
  PyObject *PyMgpModuleType##capital_type(PyObject * /*mod*/, PyObject *Py_UNUSED(ignored)) { \
    mgp_type *type{nullptr};                                                                  \
    if (RaiseExceptionFromErrorCode(mgp_type_##small_type(&type))) {                          \
      return nullptr;                                                                         \
    }                                                                                         \
    return MakePyCypherType(type);                                                            \
  }

namespace {
DEFINE_PY_MGP_MODULE_TYPE(Any, any);
DEFINE_PY_MGP_MODULE_TYPE(Bool, bool);
DEFINE_PY_MGP_MODULE_TYPE(String, string);
DEFINE_PY_MGP_MODULE_TYPE(Int, int);
DEFINE_PY_MGP_MODULE_TYPE(Float, float);
DEFINE_PY_MGP_MODULE_TYPE(Number, number);
DEFINE_PY_MGP_MODULE_TYPE(Map, map);
DEFINE_PY_MGP_MODULE_TYPE(Node, node);
DEFINE_PY_MGP_MODULE_TYPE(Relationship, relationship);
DEFINE_PY_MGP_MODULE_TYPE(Path, path);
DEFINE_PY_MGP_MODULE_TYPE(Date, date);
DEFINE_PY_MGP_MODULE_TYPE(LocalTime, local_time);
DEFINE_PY_MGP_MODULE_TYPE(LocalDateTime, local_date_time);
DEFINE_PY_MGP_MODULE_TYPE(Duration, duration);
DEFINE_PY_MGP_MODULE_TYPE(ZonedDateTime, zoned_date_time);
DEFINE_PY_MGP_MODULE_TYPE(Point2d, point_2d);
DEFINE_PY_MGP_MODULE_TYPE(Point3d, point_3d);
DEFINE_PY_MGP_MODULE_TYPE(Enum, enum);
}  // namespace

static PyMethodDef PyMgpModuleMethods[] = {
    {"type_nullable",
     PyMgpModuleTypeNullable,
     METH_O,
     "Build a type representing either a `null` value or a value of given "
     "type."},
    {"type_list", PyMgpModuleTypeList, METH_O, "Build a type representing a list of values of given type."},
    {"type_any", PyMgpModuleTypeAny, METH_NOARGS, "Get the type representing any value that isn't `null`."},
    {"type_bool", PyMgpModuleTypeBool, METH_NOARGS, "Get the type representing boolean values."},
    {"type_string", PyMgpModuleTypeString, METH_NOARGS, "Get the type representing string values."},
    {"type_int", PyMgpModuleTypeInt, METH_NOARGS, "Get the type representing integer values."},
    {"type_float", PyMgpModuleTypeFloat, METH_NOARGS, "Get the type representing floating-point values."},
    {"type_number", PyMgpModuleTypeNumber, METH_NOARGS, "Get the type representing any number value."},
    {"type_map", PyMgpModuleTypeMap, METH_NOARGS, "Get the type representing map values."},
    {"type_node", PyMgpModuleTypeNode, METH_NOARGS, "Get the type representing graph node values."},
    {"type_relationship",
     PyMgpModuleTypeRelationship,
     METH_NOARGS,
     "Get the type representing graph relationship values."},
    {"type_path",
     PyMgpModuleTypePath,
     METH_NOARGS,
     "Get the type representing a graph path (walk) from one node to another."},
    {"type_date", PyMgpModuleTypeDate, METH_NOARGS, "Get the type representing a Date."},
    {"type_local_time", PyMgpModuleTypeLocalTime, METH_NOARGS, "Get the type representing a LocalTime."},
    {"type_local_date_time", PyMgpModuleTypeLocalDateTime, METH_NOARGS, "Get the type representing a LocalDateTime."},
    {"type_duration", PyMgpModuleTypeDuration, METH_NOARGS, "Get the type representing a Duration."},
    {"type_zoned_date_time", PyMgpModuleTypeZonedDateTime, METH_NOARGS, "Get the type representing a ZonedDateTime."},
    {"type_point_2d", PyMgpModuleTypePoint2d, METH_NOARGS, "Get the type representing a Point2d."},
    {"type_point_3d", PyMgpModuleTypePoint3d, METH_NOARGS, "Get the type representing a Point3d."},
    {"type_enum", PyMgpModuleTypeEnum, METH_NOARGS, "Get the type representing an Enum."},
    {nullptr, {}, {}, {}},
};

// clang-format off
static PyModuleDef PyMgpModule = {
    PyModuleDef_HEAD_INIT,
    .m_name = "_mgp",
    .m_doc = "Contains raw bindings to mg_procedure.h C API.",
    .m_size = -1,
    .m_methods = PyMgpModuleMethods,
};
// clang-format on

// clang-format off
struct PyPropertiesIterator {
  PyObject_HEAD
  mgp_properties_iterator *it;
  PyGraph *py_graph;
};

// clang-format on

void PyPropertiesIteratorDealloc(PyPropertiesIterator *self) {
  MG_ASSERT(self->it);
  MG_ASSERT(self->py_graph);
  // Avoid invoking `mgp_properties_iterator_destroy` if we are not in valid
  // execution context. The query execution should free all memory used during
  // execution, so we may cause a double free issue.
  if (self->py_graph->graph) mgp_properties_iterator_destroy(self->it);
  Py_DECREF(self->py_graph);
  HeapTypeFree(reinterpret_cast<PyObject *>(self));
}

PyObject *PyPropertiesIteratorGet(PyPropertiesIterator *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->it);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  mgp_property *property{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_properties_iterator_get(self->it, &property))) {
    return nullptr;
  }
  if (property == nullptr) {
    Py_INCREF(Py_None);
    return Py_None;
  }
  py::Object py_name(PyUnicode_FromString(property->name));
  if (!py_name) return nullptr;
  auto py_value = MgpValueToPyObject(*property->value, self->py_graph);
  if (!py_value) return nullptr;
  return PyTuple_Pack(2, py_name.Ptr(), py_value.Ptr());
}

PyObject *PyPropertiesIteratorNext(PyPropertiesIterator *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->it);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  mgp_property *property{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_properties_iterator_next(self->it, &property))) {
    return nullptr;
  }
  if (property == nullptr) {
    Py_INCREF(Py_None);
    return Py_None;
  }
  py::Object py_name(PyUnicode_FromString(property->name));
  if (!py_name) return nullptr;
  auto py_value = MgpValueToPyObject(*property->value, self->py_graph);
  if (!py_value) return nullptr;
  return PyTuple_Pack(2, py_name.Ptr(), py_value.Ptr());
}

static PyMethodDef PyPropertiesIteratorMethods[] = {
    {"get",
     reinterpret_cast<PyCFunction>(PyPropertiesIteratorGet),
     METH_NOARGS,
     "Get the current proprety pointed to by the iterator or return None."},
    {"next",
     reinterpret_cast<PyCFunction>(PyPropertiesIteratorNext),
     METH_NOARGS,
     "Advance the iterator to the next property and return it."},
    {nullptr, {}, {}, {}},
};

// NOLINTNEXTLINE(modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyPropertiesIteratorType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Wraps struct mgp_properties_iterator.")},
    {Py_tp_dealloc, reinterpret_cast<void *>(PyPropertiesIteratorDealloc)},
    {Py_tp_methods, PyPropertiesIteratorMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(misc-use-anonymous-namespace)
static PyType_Spec PyPropertiesIteratorType_spec = {
    "_mgp.PropertiesIterator",
    sizeof(PyPropertiesIterator),
    0,
    Py_TPFLAGS_DEFAULT,
    PyPropertiesIteratorType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyPropertiesIteratorType = nullptr;

// clang-format off
struct PyEdge {
  PyObject_HEAD
  mgp_edge *edge;
  PyGraph *py_graph;
};

// clang-format on

PyObject *PyEdgeGetTypeName(PyEdge *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self);
  MG_ASSERT(self->edge);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  mgp_edge_type edge_type{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_edge_get_type(self->edge, &edge_type))) {
    return nullptr;
  }
  return PyUnicode_FromString(edge_type.name);
}

PyObject *PyEdgeFromVertex(PyEdge *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self);
  MG_ASSERT(self->edge);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  return MakePyVertex(self->edge->from, self->py_graph);
}

PyObject *PyEdgeToVertex(PyEdge *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self);
  MG_ASSERT(self->edge);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  return MakePyVertex(self->edge->to, self->py_graph);
}

void PyEdgeDealloc(PyEdge *self) {
  MG_ASSERT(self->edge);
  MG_ASSERT(self->py_graph);
  // Avoid invoking `mgp_edge_destroy` if we are not in valid execution context.
  // The query execution should free all memory used during execution, so we may
  // cause a double free issue.
  if (self->py_graph->graph) mgp_edge_destroy(self->edge);
  Py_DECREF(self->py_graph);
  HeapTypeFree(reinterpret_cast<PyObject *>(self));
}

PyObject *PyEdgeIsValid(PyEdge *self, PyObject *Py_UNUSED(ignored)) {
  return PyBool_FromLong(self->py_graph && self->py_graph->graph);
}

PyObject *PyEdgeUnderlyingGraphIsMutable(PyEdge *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self);
  MG_ASSERT(self->edge);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  return PyBool_FromLong(CallBool(mgp_graph_is_mutable, self->py_graph->graph));
}

PyObject *PyEdgeGetId(PyEdge *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self);
  MG_ASSERT(self->edge);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  mgp_edge_id edge_id{0};
  if (RaiseExceptionFromErrorCode(mgp_edge_get_id(self->edge, &edge_id))) {
    return nullptr;
  }
  return PyLong_FromLongLong(edge_id.as_int);
}

PyObject *PyEdgeIterProperties(PyEdge *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self);
  MG_ASSERT(self->edge);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  mgp_properties_iterator *properties_it{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_edge_iter_properties(self->edge, self->py_graph->memory, &properties_it))) {
    return nullptr;
  }
  auto *py_properties_it = MakeHeapInstance<PyPropertiesIterator>(PyPropertiesIteratorType);
  if (!py_properties_it) {
    mgp_properties_iterator_destroy(properties_it);
    return nullptr;
  }
  py_properties_it->it = properties_it;
  Py_INCREF(self->py_graph);
  py_properties_it->py_graph = self->py_graph;
  return reinterpret_cast<PyObject *>(py_properties_it);
}

PyObject *PyEdgeGetProperty(PyEdge *self, PyObject *args) {
  MG_ASSERT(self);
  MG_ASSERT(self->edge);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  const char *prop_name = nullptr;
  if (!PyArg_ParseTuple(args, "s", &prop_name)) return nullptr;
  mgp_value *prop_value{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_edge_get_property(self->edge, prop_name, self->py_graph->memory, &prop_value))) {
    return nullptr;
  }
  auto py_prop_value = MgpValueToPyObject(*prop_value, self->py_graph);
  mgp_value_destroy(prop_value);
  return py_prop_value.Steal();
}

PyObject *PyEdgeSetProperty(PyEdge *self, PyObject *args) {
  MG_ASSERT(self);
  MG_ASSERT(self->edge);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  const char *prop_name = nullptr;
  PyObject *py_value{nullptr};
  if (!PyArg_ParseTuple(args, "sO", &prop_name, &py_value)) {
    return nullptr;
  }
  MgpUniquePtr<mgp_value> prop_value{PyObjectToMgpValueWithPythonExceptions(py_value, self->py_graph->memory),
                                     mgp_value_destroy};

  if (prop_value == nullptr ||
      RaiseExceptionFromErrorCode(mgp_edge_set_property(self->edge, prop_name, prop_value.get()))) {
    return nullptr;
  }
  Py_RETURN_NONE;
}

PyObject *PyEdgeSetProperties(PyEdge *self, PyObject *args) {
  MG_ASSERT(self);
  MG_ASSERT(self->edge);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);

  PyObject *props{nullptr};
  if (!PyArg_ParseTuple(args, "O", &props)) {
    return nullptr;
  }

  MgpUniquePtr<mgp_map> properties_map{nullptr, mgp_map_destroy};
  const auto map_err = CreateMgpObject(properties_map, mgp_map_make_empty, self->py_graph->memory);

  if (map_err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
    throw std::bad_alloc{};
  }
  if (map_err != mgp_error::MGP_ERROR_NO_ERROR) {
    throw std::runtime_error{"Unexpected error during creating mgp_map"};
  }

  PyObject *key{nullptr};
  PyObject *value{nullptr};
  Py_ssize_t pos{0};
  while (PyDict_Next(props, &pos, &key, &value)) {
    // NOLINTNEXTLINE(hicpp-signed-bitwise)
    if (!PyUnicode_Check(key)) {
      throw std::invalid_argument("Dictionary keys must be strings");
    }

    const char *k = PyUnicode_AsUTF8(key);

    if (!k) {
      PyErr_Clear();
      throw std::bad_alloc{};
    }

    MgpUniquePtr<mgp_value> prop_value{PyObjectToMgpValueWithPythonExceptions(value, self->py_graph->memory),
                                       mgp_value_destroy};

    if (const auto err = mgp_map_insert(properties_map.get(), k, prop_value.get());
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error during inserting an item to mgp_map"};
    }
  }

  if (RaiseExceptionFromErrorCode(mgp_edge_set_properties(self->edge, properties_map.get()))) {
    return nullptr;
  }

  Py_RETURN_NONE;
}

static PyMethodDef PyEdgeMethods[] = {
    {"__reduce__", reinterpret_cast<PyCFunction>(DisallowPickleAndCopy), METH_NOARGS, "__reduce__ is not supported."},
    {"is_valid",
     reinterpret_cast<PyCFunction>(PyEdgeIsValid),
     METH_NOARGS,
     "Return True if the edge is in valid context and may be used."},
    {"underlying_graph_is_mutable",
     reinterpret_cast<PyCFunction>(PyEdgeUnderlyingGraphIsMutable),
     METH_NOARGS,
     "Return True if the edge is mutable and can be modified."},
    {"get_id", reinterpret_cast<PyCFunction>(PyEdgeGetId), METH_NOARGS, "Return edge id."},
    {"get_type_name", reinterpret_cast<PyCFunction>(PyEdgeGetTypeName), METH_NOARGS, "Return the edge's type name."},
    {"from_vertex", reinterpret_cast<PyCFunction>(PyEdgeFromVertex), METH_NOARGS, "Return the edge's source vertex."},
    {"to_vertex", reinterpret_cast<PyCFunction>(PyEdgeToVertex), METH_NOARGS, "Return the edge's destination vertex."},
    {"iter_properties",
     reinterpret_cast<PyCFunction>(PyEdgeIterProperties),
     METH_NOARGS,
     "Return _mgp.PropertiesIterator for this edge."},
    {"get_property",
     reinterpret_cast<PyCFunction>(PyEdgeGetProperty),
     METH_VARARGS,
     "Return edge property with given name."},
    {"set_property",
     reinterpret_cast<PyCFunction>(PyEdgeSetProperty),
     METH_VARARGS,
     "Set the value of the property on the edge."},
    {"set_properties",
     reinterpret_cast<PyCFunction>(PyEdgeSetProperties),
     METH_VARARGS,
     "Set the values of the properties on the edge."},
    {nullptr, {}, {}, {}},
};

PyObject *PyEdgeRichCompare(PyObject *self, PyObject *other, int op);

// NOLINTNEXTLINE(modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyEdgeType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Wraps struct mgp_edge.")},
    {Py_tp_dealloc, reinterpret_cast<void *>(PyEdgeDealloc)},
    {Py_tp_richcompare, reinterpret_cast<void *>(PyEdgeRichCompare)},
    {Py_tp_methods, PyEdgeMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(misc-use-anonymous-namespace)
static PyType_Spec PyEdgeType_spec = {
    "_mgp.Edge",
    sizeof(PyEdge),
    0,
    Py_TPFLAGS_DEFAULT,
    PyEdgeType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyEdgeType = nullptr;

PyObject *MakePyEdgeWithoutCopy(mgp_edge &edge, PyGraph *py_graph) {
  MG_ASSERT(py_graph);
  MG_ASSERT(py_graph->graph && py_graph->memory);
  MG_ASSERT(edge.GetMemoryResource() == py_graph->memory->impl);
  auto *py_edge = MakeHeapInstance<PyEdge>(PyEdgeType);
  if (!py_edge) return nullptr;
  py_edge->edge = &edge;
  py_edge->py_graph = py_graph;
  Py_INCREF(py_graph);  // NOLINT(cppcoreguidelines-pro-type-cstyle-cast)
  return reinterpret_cast<PyObject *>(py_edge);
}

/// Create an instance of `_mgp.Edge` class.
///
/// The created instance references an existing `_mgp.Graph` instance, which
/// marks the execution context.
PyObject *MakePyEdge(mgp_edge &edge, PyGraph *py_graph) {
  MG_ASSERT(py_graph);
  MG_ASSERT(py_graph->graph && py_graph->memory);
  MgpUniquePtr<mgp_edge> edge_copy{nullptr, mgp_edge_destroy};
  if (RaiseExceptionFromErrorCode(CreateMgpObject(edge_copy, mgp_edge_copy, &edge, py_graph->memory))) {
    return nullptr;
  }
  auto *py_edge = MakePyEdgeWithoutCopy(*edge_copy, py_graph);
  if (py_edge != nullptr) {
    static_cast<void>(edge_copy.release());
  }
  return py_edge;
}

PyObject *PyEdgeRichCompare(PyObject *self, PyObject *other, int op) {
  MG_ASSERT(self);
  MG_ASSERT(other);

  if (Py_TYPE(self) != PyEdgeType || Py_TYPE(other) != PyEdgeType || op != Py_EQ) {
    Py_RETURN_NOTIMPLEMENTED;
  }

  auto *e1 = reinterpret_cast<PyEdge *>(self);
  auto *e2 = reinterpret_cast<PyEdge *>(other);
  MG_ASSERT(e1->edge);
  MG_ASSERT(e2->edge);
  return PyBool_FromLong(Call<int>(mgp_edge_equal, e1->edge, e2->edge));
}

// clang-format off
struct PyVertex {
  PyObject_HEAD
  mgp_vertex *vertex;
  PyGraph *py_graph;
};

// clang-format on

void PyVertexDealloc(PyVertex *self) {
  MG_ASSERT(self->vertex);
  MG_ASSERT(self->py_graph);
  // Avoid invoking `mgp_vertex_destroy` if we are not in valid execution
  // context. The query execution should free all memory used during
  // execution, so  we may cause a double free issue.
  if (self->py_graph->graph) mgp_vertex_destroy(self->vertex);
  Py_DECREF(self->py_graph);
  HeapTypeFree(reinterpret_cast<PyObject *>(self));
}

PyObject *PyVertexIsValid(PyVertex *self, PyObject *Py_UNUSED(ignored)) {
  return PyBool_FromLong(self->py_graph && self->py_graph->graph);
}

PyObject *PyVertexUnderlyingGraphIsMutable(PyVertex *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self);
  MG_ASSERT(self->vertex);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  return PyBool_FromLong(CallBool(mgp_graph_is_mutable, self->py_graph->graph));
}

PyObject *PyVertexGetId(PyVertex *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self);
  MG_ASSERT(self->vertex);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  mgp_vertex_id id{};
  if (RaiseExceptionFromErrorCode(mgp_vertex_get_id(self->vertex, &id))) {
    return nullptr;
  }
  return PyLong_FromLongLong(id.as_int);
}

PyObject *PyVertexLabelsCount(PyVertex *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self);
  MG_ASSERT(self->vertex);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  size_t label_count{0};
  if (RaiseExceptionFromErrorCode(mgp_vertex_labels_count(self->vertex, &label_count))) {
    return nullptr;
  }
  return PyLong_FromSize_t(label_count);
}

PyObject *PyVertexLabelAt(PyVertex *self, PyObject *args) {
  MG_ASSERT(self);
  MG_ASSERT(self->vertex);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  static_assert(std::numeric_limits<Py_ssize_t>::max() <= std::numeric_limits<size_t>::max());
  Py_ssize_t id;
  if (!PyArg_ParseTuple(args, "n", &id)) {
    return nullptr;
  }
  mgp_label label{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_vertex_label_at(self->vertex, id, &label))) {
    return nullptr;
  }
  return PyUnicode_FromString(label.name);
}

PyObject *PyVertexIterInEdges(PyVertex *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self);
  MG_ASSERT(self->vertex);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  mgp_edges_iterator *edges_it{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_vertex_iter_in_edges(self->vertex, self->py_graph->memory, &edges_it))) {
    return nullptr;
  }
  auto *py_edges_it = MakeHeapInstance<PyEdgesIterator>(PyEdgesIteratorType);
  if (!py_edges_it) {
    mgp_edges_iterator_destroy(edges_it);
    return nullptr;
  }
  py_edges_it->it = edges_it;
  Py_INCREF(self->py_graph);
  py_edges_it->py_graph = self->py_graph;
  return reinterpret_cast<PyObject *>(py_edges_it);
}

PyObject *PyVertexIterOutEdges(PyVertex *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self);
  MG_ASSERT(self->vertex);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  mgp_edges_iterator *edges_it{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_vertex_iter_out_edges(self->vertex, self->py_graph->memory, &edges_it))) {
    return nullptr;
  }
  auto *py_edges_it = MakeHeapInstance<PyEdgesIterator>(PyEdgesIteratorType);
  if (!py_edges_it) {
    mgp_edges_iterator_destroy(edges_it);
    return nullptr;
  }
  py_edges_it->it = edges_it;
  Py_INCREF(self->py_graph);
  py_edges_it->py_graph = self->py_graph;
  return reinterpret_cast<PyObject *>(py_edges_it);
}

PyObject *PyVertexIterProperties(PyVertex *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self);
  MG_ASSERT(self->vertex);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  mgp_properties_iterator *properties_it{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_vertex_iter_properties(self->vertex, self->py_graph->memory, &properties_it))) {
    return nullptr;
  }
  auto *py_properties_it = MakeHeapInstance<PyPropertiesIterator>(PyPropertiesIteratorType);
  if (!py_properties_it) {
    mgp_properties_iterator_destroy(properties_it);
    return nullptr;
  }
  py_properties_it->it = properties_it;
  Py_INCREF(self->py_graph);
  py_properties_it->py_graph = self->py_graph;
  return reinterpret_cast<PyObject *>(py_properties_it);
}

PyObject *PyVertexGetProperty(PyVertex *self, PyObject *args) {
  MG_ASSERT(self);
  MG_ASSERT(self->vertex);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  const char *prop_name{nullptr};
  if (!PyArg_ParseTuple(args, "s", &prop_name)) {
    return nullptr;
  }
  mgp_value *prop_value{nullptr};
  if (RaiseExceptionFromErrorCode(
          mgp_vertex_get_property(self->vertex, prop_name, self->py_graph->memory, &prop_value))) {
    return nullptr;
  }
  auto py_prop_value = MgpValueToPyObject(*prop_value, self->py_graph);
  mgp_value_destroy(prop_value);
  return py_prop_value.Steal();
}

PyObject *PyVertexSetProperty(PyVertex *self, PyObject *args) {
  MG_ASSERT(self);
  MG_ASSERT(self->vertex);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  const char *prop_name = nullptr;
  PyObject *py_value{nullptr};
  if (!PyArg_ParseTuple(args, "sO", &prop_name, &py_value)) {
    return nullptr;
  }
  MgpUniquePtr<mgp_value> prop_value{PyObjectToMgpValueWithPythonExceptions(py_value, self->py_graph->memory),
                                     mgp_value_destroy};

  if (prop_value == nullptr ||
      RaiseExceptionFromErrorCode(mgp_vertex_set_property(self->vertex, prop_name, prop_value.get()))) {
    return nullptr;
  }
  Py_RETURN_NONE;
}

PyObject *PyVertexSetProperties(PyVertex *self, PyObject *args) {
  MG_ASSERT(self);
  MG_ASSERT(self->vertex);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);

  PyObject *props{nullptr};
  if (!PyArg_ParseTuple(args, "O", &props)) {
    return nullptr;
  }

  MgpUniquePtr<mgp_map> properties_map{nullptr, mgp_map_destroy};
  const auto map_err = CreateMgpObject(properties_map, mgp_map_make_empty, self->py_graph->memory);

  if (map_err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
    throw std::bad_alloc{};
  }
  if (map_err != mgp_error::MGP_ERROR_NO_ERROR) {
    throw std::runtime_error{"Unexpected error during creating mgp_map"};
  }

  PyObject *key{nullptr};
  PyObject *value{nullptr};
  Py_ssize_t pos{0};
  while (PyDict_Next(props, &pos, &key, &value)) {
    // NOLINTNEXTLINE(hicpp-signed-bitwise)
    if (!PyUnicode_Check(key)) {
      throw std::invalid_argument("Dictionary keys must be strings");
    }

    const char *k = PyUnicode_AsUTF8(key);

    if (!k) {
      PyErr_Clear();
      throw std::bad_alloc{};
    }

    MgpUniquePtr<mgp_value> prop_value{PyObjectToMgpValueWithPythonExceptions(value, self->py_graph->memory),
                                       mgp_value_destroy};

    if (const auto err = mgp_map_insert(properties_map.get(), k, prop_value.get());
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error during inserting an item to mgp_map"};
    }
  }

  if (RaiseExceptionFromErrorCode(mgp_vertex_set_properties(self->vertex, properties_map.get()))) {
    return nullptr;
  }

  Py_RETURN_NONE;
}

PyObject *PyVertexAddLabel(PyVertex *self, PyObject *args) {
  MG_ASSERT(self);
  MG_ASSERT(self->vertex);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  const char *label_name = nullptr;
  if (!PyArg_ParseTuple(args, "s", &label_name)) {
    return nullptr;
  }
  if (RaiseExceptionFromErrorCode(mgp_vertex_add_label(self->vertex, mgp_label{label_name}))) {
    return nullptr;
  }
  Py_RETURN_NONE;
}

PyObject *PyVertexRemoveLabel(PyVertex *self, PyObject *args) {
  MG_ASSERT(self);
  MG_ASSERT(self->vertex);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  const char *label_name = nullptr;
  if (!PyArg_ParseTuple(args, "s", &label_name)) {
    return nullptr;
  }
  if (RaiseExceptionFromErrorCode(mgp_vertex_remove_label(self->vertex, mgp_label{label_name}))) {
    return nullptr;
  }
  Py_RETURN_NONE;
}

static PyMethodDef PyVertexMethods[] = {
    {"__reduce__", reinterpret_cast<PyCFunction>(DisallowPickleAndCopy), METH_NOARGS, "__reduce__ is not supported."},
    {"is_valid",
     reinterpret_cast<PyCFunction>(PyVertexIsValid),
     METH_NOARGS,
     "Return True if the vertex is in valid context and may be used."},
    {"underlying_graph_is_mutable",
     reinterpret_cast<PyCFunction>(PyVertexUnderlyingGraphIsMutable),
     METH_NOARGS,
     "Return True if the vertex is mutable and can be modified."},
    {"get_id", reinterpret_cast<PyCFunction>(PyVertexGetId), METH_NOARGS, "Return vertex id."},
    {"labels_count",
     reinterpret_cast<PyCFunction>(PyVertexLabelsCount),
     METH_NOARGS,
     "Return number of lables of a vertex."},
    {"label_at",
     reinterpret_cast<PyCFunction>(PyVertexLabelAt),
     METH_VARARGS,
     "Return label of a vertex on a given index."},
    {"add_label", reinterpret_cast<PyCFunction>(PyVertexAddLabel), METH_VARARGS, "Add the label to the vertex."},
    {"remove_label",
     reinterpret_cast<PyCFunction>(PyVertexRemoveLabel),
     METH_VARARGS,
     "Remove the label from the vertex."},
    {"iter_in_edges",
     reinterpret_cast<PyCFunction>(PyVertexIterInEdges),
     METH_NOARGS,
     "Return _mgp.EdgesIterator for in edges."},
    {"iter_out_edges",
     reinterpret_cast<PyCFunction>(PyVertexIterOutEdges),
     METH_NOARGS,
     "Return _mgp.EdgesIterator for out edges."},
    {"iter_properties",
     reinterpret_cast<PyCFunction>(PyVertexIterProperties),
     METH_NOARGS,
     "Return _mgp.PropertiesIterator for this vertex."},
    {"get_property",
     reinterpret_cast<PyCFunction>(PyVertexGetProperty),
     METH_VARARGS,
     "Return vertex property with given name."},
    {"set_property",
     reinterpret_cast<PyCFunction>(PyVertexSetProperty),
     METH_VARARGS,
     "Set the value of the property on the vertex."},
    {"set_properties",
     reinterpret_cast<PyCFunction>(PyVertexSetProperties),
     METH_VARARGS,
     "Set the values of the properties on the vertex."},
    {nullptr, {}, {}, {}},
};

PyObject *PyVertexRichCompare(PyObject *self, PyObject *other, int op);

// NOLINTNEXTLINE(modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyVertexType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Wraps struct mgp_vertex.")},
    {Py_tp_dealloc, reinterpret_cast<void *>(PyVertexDealloc)},
    {Py_tp_richcompare, reinterpret_cast<void *>(PyVertexRichCompare)},
    {Py_tp_methods, PyVertexMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(misc-use-anonymous-namespace)
static PyType_Spec PyVertexType_spec = {
    "_mgp.Vertex",
    sizeof(PyVertex),
    0,
    Py_TPFLAGS_DEFAULT,
    PyVertexType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyVertexType = nullptr;

PyObject *MakePyVertexWithoutCopy(mgp_vertex &vertex, PyGraph *py_graph) {
  MG_ASSERT(py_graph);
  MG_ASSERT(py_graph->graph && py_graph->memory);
  MG_ASSERT(vertex.GetMemoryResource() == py_graph->memory->impl);
  auto *py_vertex = MakeHeapInstance<PyVertex>(PyVertexType);
  if (!py_vertex) return nullptr;
  py_vertex->vertex = &vertex;
  py_vertex->py_graph = py_graph;
  Py_INCREF(py_graph);
  return reinterpret_cast<PyObject *>(py_vertex);
}

PyObject *MakePyVertex(mgp_vertex &vertex, PyGraph *py_graph) {
  MG_ASSERT(py_graph);
  MG_ASSERT(py_graph->graph && py_graph->memory);

  MgpUniquePtr<mgp_vertex> vertex_copy{nullptr, mgp_vertex_destroy};
  if (RaiseExceptionFromErrorCode(CreateMgpObject(vertex_copy, mgp_vertex_copy, &vertex, py_graph->memory))) {
    return nullptr;
  }
  auto *py_vertex = MakePyVertexWithoutCopy(*vertex_copy, py_graph);
  if (py_vertex != nullptr) {
    static_cast<void>(vertex_copy.release());
  }
  return py_vertex;
}

PyObject *PyVertexRichCompare(PyObject *self, PyObject *other, int op) {
  MG_ASSERT(self);
  MG_ASSERT(other);

  if (Py_TYPE(self) != PyVertexType || Py_TYPE(other) != PyVertexType || op != Py_EQ) {
    Py_RETURN_NOTIMPLEMENTED;
  }

  auto *v1 = reinterpret_cast<PyVertex *>(self);
  auto *v2 = reinterpret_cast<PyVertex *>(other);
  MG_ASSERT(v1->vertex);
  MG_ASSERT(v2->vertex);

  return PyBool_FromLong(Call<int>(mgp_vertex_equal, v1->vertex, v2->vertex));
}

// clang-format off
struct PyPath {
  PyObject_HEAD
  mgp_path *path;
  PyGraph *py_graph;
};

// clang-format on

void PyPathDealloc(PyPath *self) {
  MG_ASSERT(self->path);
  MG_ASSERT(self->py_graph);
  // Avoid invoking `mgp_path_destroy` if we are not in valid execution
  // context. The query execution should free all memory used during
  // execution, so  we may cause a double free issue.
  if (self->py_graph->graph) mgp_path_destroy(self->path);
  Py_DECREF(self->py_graph);
  HeapTypeFree(reinterpret_cast<PyObject *>(self));
}

PyObject *PyPathIsValid(PyPath *self, PyObject *Py_UNUSED(ignored)) {
  return PyBool_FromLong(self->py_graph && self->py_graph->graph);
}

PyObject *PyPathMakeWithStart(PyTypeObject *type, PyObject *vertex);

PyObject *PyPathExpand(PyPath *self, PyObject *edge) {
  MG_ASSERT(self->path);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  if (Py_TYPE(edge) != PyEdgeType) {
    PyErr_SetString(PyExc_TypeError, "Expected a _mgp.Edge.");
    return nullptr;
  }
  auto *py_edge = reinterpret_cast<PyEdge *>(edge);

  if (RaiseExceptionFromErrorCode(mgp_path_expand(self->path, py_edge->edge))) {
    return nullptr;
  }
  Py_RETURN_NONE;
}

PyObject *PyPathPop(PyPath *self) {
  MG_ASSERT(self->path);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);

  if (RaiseExceptionFromErrorCode(mgp_path_pop(self->path))) {
    return nullptr;
  }
  Py_RETURN_NONE;
}

PyObject *PyPathSize(PyPath *self, PyObject *Py_UNUSED(ignored)) {
  MG_ASSERT(self->path);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  return PyLong_FromSize_t(Call<size_t>(mgp_path_size, self->path));
}

PyObject *PyPathVertexAt(PyPath *self, PyObject *args) {
  MG_ASSERT(self->path);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  static_assert(std::numeric_limits<Py_ssize_t>::max() <= std::numeric_limits<size_t>::max());
  Py_ssize_t i;
  if (!PyArg_ParseTuple(args, "n", &i)) {
    return nullptr;
  }
  mgp_vertex *vertex{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_path_vertex_at(self->path, i, &vertex))) {
    return nullptr;
  }
  return MakePyVertex(*vertex, self->py_graph);
}

PyObject *PyPathEdgeAt(PyPath *self, PyObject *args) {
  MG_ASSERT(self->path);
  MG_ASSERT(self->py_graph);
  MG_ASSERT(self->py_graph->graph);
  static_assert(std::numeric_limits<Py_ssize_t>::max() <= std::numeric_limits<size_t>::max());
  Py_ssize_t i;
  if (!PyArg_ParseTuple(args, "n", &i)) {
    return nullptr;
  }
  mgp_edge *edge{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_path_edge_at(self->path, i, &edge))) {
    return nullptr;
  }
  return MakePyEdge(*edge, self->py_graph);
}

static PyMethodDef PyPathMethods[] = {
    {"__reduce__", reinterpret_cast<PyCFunction>(DisallowPickleAndCopy), METH_NOARGS, "__reduce__ is not supported"},
    {"is_valid",
     reinterpret_cast<PyCFunction>(PyPathIsValid),
     METH_NOARGS,
     "Return True if Path is in valid context and may be used."},
    {"make_with_start",
     reinterpret_cast<PyCFunction>(PyPathMakeWithStart),
     METH_O | METH_CLASS,
     "Create a path with a starting vertex."},
    {"expand",
     reinterpret_cast<PyCFunction>(PyPathExpand),
     METH_O,
     "Append an edge continuing from the last vertex on the path."},
    {"pop",
     reinterpret_cast<PyCFunction>(PyPathPop),
     METH_NOARGS,
     "Remove the last node and the last relationship from the path."},
    {"size", reinterpret_cast<PyCFunction>(PyPathSize), METH_NOARGS, "Return the number of edges in a mgp_path."},
    {"vertex_at",
     reinterpret_cast<PyCFunction>(PyPathVertexAt),
     METH_VARARGS,
     "Return the vertex from a path at given index."},
    {"edge_at",
     reinterpret_cast<PyCFunction>(PyPathEdgeAt),
     METH_VARARGS,
     "Return the edge from a path at given index."},
    {nullptr, {}, {}, {}},
};

// NOLINTNEXTLINE(modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyPathType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Wraps struct mgp_path.")},
    {Py_tp_dealloc, reinterpret_cast<void *>(PyPathDealloc)},
    {Py_tp_methods, PyPathMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(misc-use-anonymous-namespace)
static PyType_Spec PyPathType_spec = {
    "_mgp.Path",
    sizeof(PyPath),
    0,
    Py_TPFLAGS_DEFAULT,
    PyPathType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyPathType = nullptr;

PyObject *MakePyPath(mgp_path *path, PyGraph *py_graph) {
  MG_ASSERT(path);
  MG_ASSERT(py_graph->graph && py_graph->memory);
  MG_ASSERT(path->GetMemoryResource() == py_graph->memory->impl);
  auto *py_path = MakeHeapInstance<PyPath>(PyPathType);
  if (!py_path) return nullptr;
  py_path->path = path;
  py_path->py_graph = py_graph;
  Py_INCREF(py_graph);
  return reinterpret_cast<PyObject *>(py_path);
}

PyObject *MakePyPath(mgp_path &path, PyGraph *py_graph) {
  MG_ASSERT(py_graph);
  MG_ASSERT(py_graph->graph && py_graph->memory);
  mgp_path *path_copy{nullptr};

  if (RaiseExceptionFromErrorCode(mgp_path_copy(&path, py_graph->memory, &path_copy))) {
    return nullptr;
  }
  auto *py_path = MakePyPath(path_copy, py_graph);
  if (!py_path) mgp_path_destroy(path_copy);
  return py_path;
}

PyObject *PyPathMakeWithStart(PyTypeObject *type, PyObject *vertex) {
  if (type != PyPathType) {
    PyErr_SetString(PyExc_TypeError, "Expected '<class _mgp.Path>' as the first argument.");
    return nullptr;
  }
  if (Py_TYPE(vertex) != PyVertexType) {
    PyErr_SetString(PyExc_TypeError, "Expected a '_mgp.Vertex' as the second argument.");
    return nullptr;
  }
  auto *py_vertex = reinterpret_cast<PyVertex *>(vertex);
  mgp_path *path{nullptr};
  if (RaiseExceptionFromErrorCode(mgp_path_make_with_start(py_vertex->vertex, py_vertex->py_graph->memory, &path))) {
    return nullptr;
  }
  auto *py_path = MakePyPath(path, py_vertex->py_graph);
  if (!py_path) mgp_path_destroy(path);
  return py_path;
}

// clang-format off
struct PyLogger {
  PyObject_HEAD
};

// clang-format on

PyObject *PyLoggerLog(PyLogger *self, PyObject *args, const mgp_log_level level) {
  MG_ASSERT(self);
  const char *out = nullptr;
  if (!PyArg_ParseTuple(args, "s", &out)) {
    return nullptr;
  }

  if (RaiseExceptionFromErrorCode(mgp_log(level, out))) {
    return nullptr;
  }

  Py_RETURN_NONE;
}

PyObject *PyLoggerLogInfo(PyLogger *self, PyObject *args) {
  return PyLoggerLog(self, args, mgp_log_level::MGP_LOG_LEVEL_INFO);
}

PyObject *PyLoggerLogWarning(PyLogger *self, PyObject *args) {
  return PyLoggerLog(self, args, mgp_log_level::MGP_LOG_LEVEL_WARN);
}

PyObject *PyLoggerLogError(PyLogger *self, PyObject *args) {
  return PyLoggerLog(self, args, mgp_log_level::MGP_LOG_LEVEL_ERROR);
}

PyObject *PyLoggerLogCritical(PyLogger *self, PyObject *args) {
  return PyLoggerLog(self, args, mgp_log_level::MGP_LOG_LEVEL_CRITICAL);
}

PyObject *PyLoggerLogTrace(PyLogger *self, PyObject *args) {
  return PyLoggerLog(self, args, mgp_log_level::MGP_LOG_LEVEL_TRACE);
}

PyObject *PyLoggerLogDebug(PyLogger *self, PyObject *args) {
  return PyLoggerLog(self, args, mgp_log_level::MGP_LOG_LEVEL_DEBUG);
}

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
static PyMethodDef PyLoggerMethods[] = {
    {"__reduce__", reinterpret_cast<PyCFunction>(DisallowPickleAndCopy), METH_NOARGS, "__reduce__ is not supported"},
    {"info",
     reinterpret_cast<PyCFunction>(PyLoggerLogInfo),
     METH_VARARGS,
     "Logs a message with level INFO on this logger."},
    {"warning",
     reinterpret_cast<PyCFunction>(PyLoggerLogWarning),
     METH_VARARGS,
     "Logs a message with level WARNNING on this logger."},
    {"error",
     reinterpret_cast<PyCFunction>(PyLoggerLogError),
     METH_VARARGS,
     "Logs a message with level ERROR on this logger."},
    {"critical",
     reinterpret_cast<PyCFunction>(PyLoggerLogCritical),
     METH_VARARGS,
     "Logs a message with level CRITICAL on this logger."},
    {"trace",
     reinterpret_cast<PyCFunction>(PyLoggerLogTrace),
     METH_VARARGS,
     "Logs a message with level TRACE on this logger."},
    {"debug",
     reinterpret_cast<PyCFunction>(PyLoggerLogDebug),
     METH_VARARGS,
     "Logs a message with level DEBUG on this logger."},
    {nullptr, {}, {}, {}},
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,modernize-avoid-c-arrays,misc-use-anonymous-namespace)
static PyType_Slot PyLoggerType_slots[] = {
    {Py_tp_doc, const_cast<char *>("Logging API.")},
    {Py_tp_methods, PyLoggerMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyType_Spec PyLoggerType_spec = {
    "_mgp.Logger",
    sizeof(PyLogger),
    0,
    Py_TPFLAGS_DEFAULT,
    PyLoggerType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-use-anonymous-namespace)
static PyTypeObject *PyLoggerType = nullptr;

struct PyUtils {
  PyObject_HEAD
};

namespace {
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
PyMethodDef PyUtilsMethods[] = {  // NOSONAR
    {"is_enterprise_valid",
     reinterpret_cast<PyCFunction>(MgpIsEnterpriseValid),
     METH_NOARGS | METH_STATIC,
     "Check if enterprise license is valid."},
    {nullptr, {}, {}, {}}};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,modernize-avoid-c-arrays)
PyType_Slot PyUtilsType_slots[] = {
    // NOSONAR
    {Py_tp_doc, const_cast<char *>("Utils API.")},
    {Py_tp_methods, PyUtilsMethods},
    {0, nullptr},
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
PyType_Spec PyUtilsType_spec = {
    // NOSONAR
    "_mgp.Utils",
    sizeof(PyUtils),
    0,
    Py_TPFLAGS_DEFAULT,
    PyUtilsType_slots,
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
PyTypeObject *PyUtilsType = nullptr;  // NOSONAR
}  // namespace

struct PyMgpError {
  const char *name;
  PyObject *&exception;
  PyObject *&base;
  const char *docstring;
};

bool AddModuleConstants(PyObject &module) {
  // add source type constants
  if (PyModule_AddIntConstant(&module, "SOURCE_TYPE_KAFKA", static_cast<int64_t>(mgp_source_type::KAFKA))) {
    return false;
  }
  if (PyModule_AddIntConstant(&module, "SOURCE_TYPE_PULSAR", static_cast<int64_t>(mgp_source_type::PULSAR))) {
    return false;
  }

  return true;
}

PyObject *PyInitMgpModule() {
  PyObject *mgp = PyModule_Create(&PyMgpModule);
  if (!mgp) return nullptr;

  // Heap-type registration. PyType_FromSpec creates a new heap type each call
  // and returns a new strong reference; we own that reference for the lifetime
  // of the embedded interpreter and additionally hand a borrowed reference to
  // the module via PyModule_AddObject (which steals the ref we pass).
  auto register_type = [mgp](PyTypeObject **out, PyType_Spec *spec, const char *name) -> bool {
    PyObject *type = PyType_FromSpec(spec);
    if (!type) {
      Py_DECREF(mgp);
      return false;
    }
    *out = reinterpret_cast<PyTypeObject *>(type);
    Py_INCREF(type);  // one ref for the module, one ref stays in `*out`
    if (PyModule_AddObject(mgp, name, type) < 0) {
      Py_DECREF(type);  // PyModule_AddObject failed: undo the INCREF we just did
      Py_DECREF(type);  // and drop our retained reference
      *out = nullptr;
      Py_DECREF(mgp);
      return false;
    }
    return true;
  };

  if (!AddModuleConstants(*mgp)) {
    Py_DECREF(mgp);  // consistent with register_type below: drop the module ref on failure
    return nullptr;
  }

  if (!register_type(&PyPropertiesIteratorType, &PyPropertiesIteratorType_spec, "PropertiesIterator")) return nullptr;
  if (!register_type(&PyVerticesIteratorType, &PyVerticesIteratorType_spec, "VerticesIterator")) return nullptr;
  if (!register_type(&PyEdgesIteratorType, &PyEdgesIteratorType_spec, "EdgesIterator")) return nullptr;
  if (!register_type(&PyGraphType, &PyGraphType_spec, "Graph")) return nullptr;
  if (!register_type(&PyEdgeType, &PyEdgeType_spec, "Edge")) return nullptr;
  if (!register_type(&PyQueryProcType, &PyQueryProcType_spec, "Proc")) return nullptr;
  if (!register_type(&PyMagicFuncType, &PyMagicFuncType_spec, "Func")) return nullptr;
  if (!register_type(&PyQueryModuleType, &PyQueryModuleType_spec, "Module")) return nullptr;
  if (!register_type(&PyVertexType, &PyVertexType_spec, "Vertex")) return nullptr;
  if (!register_type(&PyPathType, &PyPathType_spec, "Path")) return nullptr;
  if (!register_type(&PyCypherTypeType, &PyCypherTypeType_spec, "Type")) return nullptr;
  if (!register_type(&PyMessagesType, &PyMessagesType_spec, "Messages")) return nullptr;
  if (!register_type(&PyMessageType, &PyMessageType_spec, "Message")) return nullptr;
  if (!register_type(&PyLoggerType, &PyLoggerType_spec, "Logger")) return nullptr;
  if (!register_type(&PyUtilsType, &PyUtilsType_spec, "Utils")) return nullptr;

  std::array py_mgp_errors{
      PyMgpError{"_mgp.UnknownError", gMgpUnknownError, PyExc_RuntimeError, nullptr},
      PyMgpError{"_mgp.UnableToAllocateError", gMgpUnableToAllocateError, PyExc_MemoryError, nullptr},
      PyMgpError{"_mgp.InsufficientBufferError", gMgpInsufficientBufferError, PyExc_BufferError, nullptr},
      PyMgpError{"_mgp.OutOfRangeError", gMgpOutOfRangeError, PyExc_BufferError, nullptr},
      PyMgpError{"_mgp.LogicErrorError", gMgpLogicErrorError, PyExc_RuntimeError, nullptr},
      PyMgpError{"_mgp.DeletedObjectError", gMgpDeletedObjectError, PyExc_RuntimeError, nullptr},
      PyMgpError{"_mgp.InvalidArgumentError", gMgpInvalidArgumentError, PyExc_ValueError, nullptr},
      PyMgpError{"_mgp.KeyAlreadyExistsError", gMgpKeyAlreadyExistsError, PyExc_RuntimeError, nullptr},
      PyMgpError{"_mgp.ImmutableObjectError", gMgpImmutableObjectError, PyExc_RuntimeError, nullptr},
      PyMgpError{"_mgp.ValueConversionError", gMgpValueConversionError, PyExc_RuntimeError, nullptr},
      PyMgpError{"_mgp.SerializationError", gMgpSerializationError, PyExc_RuntimeError, nullptr},
      PyMgpError{"_mgp.AuthorizationError", gMgpAuthorizationError, PyExc_RuntimeError, nullptr},
  };
  Py_INCREF(Py_None);

  utils::OnScopeExit clean_up{[mgp, &py_mgp_errors] {
    for (const auto &py_mgp_error : py_mgp_errors) {
      Py_XDECREF(py_mgp_error.exception);
    }
    Py_DECREF(Py_None);
    Py_DECREF(mgp);
  }};

  if (PyModule_AddObject(mgp, "_MODULE", Py_None) < 0) {
    return nullptr;
  }

  auto register_custom_error = [mgp](PyMgpError &py_mgp_error) {
    py_mgp_error.exception = PyErr_NewException(py_mgp_error.name, py_mgp_error.base, nullptr);
    if (py_mgp_error.exception == nullptr) {
      return false;
    }

    const auto *name_in_module = std::string_view(py_mgp_error.name).substr(5).data();
    return PyModule_AddObject(mgp, name_in_module, py_mgp_error.exception) == 0;
  };

  for (auto &py_mgp_error : py_mgp_errors) {
    if (!register_custom_error(py_mgp_error)) {
      return nullptr;
    }
  }
  clean_up.Disable();

  // Initialise the cached `datetime` module references. Under Py_LIMITED_API
  // we cannot use the `PyDateTime_IMPORT` capsule from `<datetime.h>`; instead
  // we import `datetime` and stash strong refs to its classes for the rest of
  // the interpreter's lifetime.
  if (!InitDateTimeRefs()) {
    Py_DECREF(mgp);
    return nullptr;
  }

  // Register the at-exit hook that flips `IsPythonFinalizing()` so that
  // destructor paths in `py::Object` skip Python C API calls during shutdown.
  py::EnsurePythonFinalizingHook();

  return mgp;
}

namespace {

template <class TFun>
auto WithMgpModule(mgp_module *module_def, const TFun &fun) {
  py::Object py_mgp(PyImport_ImportModule("_mgp"));
  MG_ASSERT(py_mgp, "Expected builtin '_mgp' to be available for import");
  py::Object py_mgp_module(py_mgp.GetAttr("_MODULE"));
  MG_ASSERT(py_mgp_module, "Expected '_mgp' to have attribute '_MODULE'");
  // Thread safety: module loading must be serialised by the caller
  // (ModuleRegistry::LoadModuleLibrary holds the registry write-lock before
  // reaching here).  The MG_ASSERT below fires if concurrent loading is
  // detected, making the invariant visible rather than silently corrupt.
  MG_ASSERT(py_mgp_module.Ptr() == Py_None,
            "Expected '_mgp._MODULE' to be None as we are just starting to "
            "import a new module. Is some other thread also importing Python "
            "modules?");
  auto *py_query_module = MakePyQueryModule(module_def);

  MG_ASSERT(py_query_module);
  MG_ASSERT(py_mgp.SetAttr("_MODULE", py_query_module));

  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-cstyle-cast)
  auto *py_logger = reinterpret_cast<PyObject *>(MakeHeapInstance<PyLogger>(PyLoggerType));
  MG_ASSERT(py_mgp.SetAttr("_LOGGER", py_logger));

  auto ret = fun();
  auto maybe_exc = py::FetchError();
  MG_ASSERT(py_mgp.SetAttr("_MODULE", Py_None));
  if (maybe_exc) {
    py::RestoreError(*maybe_exc);
  }
  return ret;
}

}  // namespace

py::Object ImportPyModule(const char *name, mgp_module *module_def) {
  return WithMgpModule(module_def, [name]() { return py::Object(PyImport_ImportModule(name)); });
}

py::Object ReloadPyModule(PyObject *py_module, mgp_module *module_def) {
  return WithMgpModule(module_def, [py_module]() { return py::Object(PyImport_ReloadModule(py_module)); });
}

py::Object MgpValueToPyObject(const mgp_value &value, PyObject *py_graph) {
  if (Py_TYPE(py_graph) != PyGraphType) {
    PyErr_SetString(PyExc_TypeError, "Expected a _mgp.Graph.");
    return nullptr;
  }
  return MgpValueToPyObject(value, reinterpret_cast<PyGraph *>(py_graph));
}

py::Object MgpValueToPyObject(const mgp_value &value, PyGraph *py_graph) {
  py::Object const py_mgp(PyImport_ImportModule("mgp"));
  return MgpValueToPyObjectImpl(value, py_graph, py_mgp.Ptr());
}

namespace {
py::Object MgpValueToPyObjectImpl(const mgp_value &value, PyGraph *py_graph, PyObject *py_mgp) {
  switch (value.type) {
    case MGP_VALUE_TYPE_NULL:
      Py_INCREF(Py_None);
      return py::Object(Py_None);
    case MGP_VALUE_TYPE_BOOL:
      return py::Object(PyBool_FromLong(value.bool_v));
    case MGP_VALUE_TYPE_INT:
      return py::Object(PyLong_FromLongLong(value.int_v));
    case MGP_VALUE_TYPE_DOUBLE:
      return py::Object(PyFloat_FromDouble(value.double_v));
    case MGP_VALUE_TYPE_STRING:
      return py::Object(PyUnicode_FromString(value.string_v.c_str()));
    case MGP_VALUE_TYPE_LIST:
      return MgpListToPyTupleImpl(value.list_v, py_graph, py_mgp);
    case MGP_VALUE_TYPE_MAP: {
      auto *map = value.map_v;
      py::Object py_dict(PyDict_New());
      if (!py_dict) {
        return nullptr;
      }
      std::visit(
          [&py_dict, py_graph, py_mgp](const auto &items) {
            for (const auto &[key, val] : items) {
              auto py_val = MgpValueToPyObjectImpl(val, py_graph, py_mgp);
              if (!py_val) {
                return;
              }
              // Unlike PyList_SET_ITEM, PyDict_SetItem does not steal the value.
              if (PyDict_SetItemString(py_dict.Ptr(), key.c_str(), py_val.Ptr()) != 0) return;
            }
          },
          map->items);
      return py_dict;
    }
    case MGP_VALUE_TYPE_VERTEX: {
      if (!py_mgp) return nullptr;
      auto *v = value.vertex_v;
      py::Object py_vertex(reinterpret_cast<PyObject *>(MakePyVertex(*v, py_graph)));
      return py::Object::FromBorrow(py_mgp).CallMethod("Vertex", py_vertex);
    }
    case MGP_VALUE_TYPE_EDGE: {
      if (!py_mgp) return nullptr;
      auto *e = value.edge_v;
      py::Object py_edge(reinterpret_cast<PyObject *>(MakePyEdge(*e, py_graph)));
      return py::Object::FromBorrow(py_mgp).CallMethod("Edge", py_edge);
    }
    case MGP_VALUE_TYPE_PATH: {
      if (!py_mgp) return nullptr;
      auto *p = value.path_v;
      py::Object py_path(reinterpret_cast<PyObject *>(MakePyPath(*p, py_graph)));
      return py::Object::FromBorrow(py_mgp).CallMethod("Path", py_path);
    }
    case MGP_VALUE_TYPE_DATE: {
      const auto &date = value.date_v->date;
      py::Object py_date(PyObject_CallFunction(g_dt_date, "iii", date.year, date.month, date.day));
      return py_date;
    }
    case MGP_VALUE_TYPE_LOCAL_TIME: {
      const auto &local_time = value.local_time_v->local_time;
      py::Object py_local_time(
          PyObject_CallFunction(g_dt_time,
                                "iiii",
                                local_time.hour,
                                local_time.minute,
                                local_time.second,
                                (local_time.millisecond * kMicrosecondsInMillisecond) + local_time.microsecond));
      return py_local_time;
    }
    case MGP_VALUE_TYPE_LOCAL_DATE_TIME: {
      const auto &local_time = value.local_date_time_v->local_date_time.local_time();
      const auto &date = value.local_date_time_v->local_date_time.date();
      py::Object py_local_date_time(
          PyObject_CallFunction(g_dt_datetime,
                                "iiiiiii",
                                date.year,
                                date.month,
                                date.day,
                                local_time.hour,
                                local_time.minute,
                                local_time.second,
                                (local_time.millisecond * kMicrosecondsInMillisecond) + local_time.microsecond));
      return py_local_date_time;
    }
    case MGP_VALUE_TYPE_DURATION: {
      const auto &duration = value.duration_v->duration;
      py::Object py_duration(PyObject_CallFunction(g_dt_timedelta,
                                                   "iii",
                                                   0,
                                                   duration.microseconds / kMicrosecondsInSecond,
                                                   duration.microseconds % kMicrosecondsInSecond));
      return py_duration;
    }
    case MGP_VALUE_TYPE_ZONED_DATE_TIME: {
      auto const local_time = value.zoned_date_time_v->zoned_date_time.AsLocalTime();
      auto const date = value.zoned_date_time_v->zoned_date_time.AsLocalDate();
      auto const offset_seconds =
          static_cast<int32_t>(value.zoned_date_time_v->zoned_date_time.OffsetSeconds().count());

      // Python's `timedelta` cannot be constructed with -negative values,
      // so convert a negative second offset to a positive one.
      int32_t days = offset_seconds / 86'400;
      int32_t seconds = offset_seconds % 86'400;
      if (seconds < 0) {
        seconds += 86'400;
        --days;
      }

      py::Object const offset_delta(PyObject_CallFunction(g_dt_timedelta, "iii", days, seconds, 0));
      if (!offset_delta) return nullptr;
      py::Object const tz(PyObject_CallFunction(g_dt_timezone, "O", offset_delta.Ptr()));
      if (!tz) return nullptr;

      py::Object py_zoned_date_time(
          PyObject_CallFunction(g_dt_datetime,
                                "iiiiiiiO",
                                date.year,
                                date.month,
                                date.day,
                                local_time.hour,
                                local_time.minute,
                                local_time.second,
                                (local_time.millisecond * kMicrosecondsInMillisecond) + local_time.microsecond,
                                tz.Ptr()));

      return py_zoned_date_time;
    }
    case MGP_VALUE_TYPE_POINT_2D: {
      if (!py_mgp) return nullptr;
      const auto &pt = value.point_2d_v->point;
      const py::Object py_x(PyFloat_FromDouble(pt.x()));
      const py::Object py_y(PyFloat_FromDouble(pt.y()));
      const py::Object py_srid(PyLong_FromLong(memgraph::storage::CrsToSrid(pt.crs()).value_of()));
      return py::Object::FromBorrow(py_mgp).CallMethod("Point2d", py_x, py_y, py_srid);
    }
    case MGP_VALUE_TYPE_POINT_3D: {
      if (!py_mgp) return nullptr;
      const auto &pt = value.point_3d_v->point;
      const py::Object py_x(PyFloat_FromDouble(pt.x()));
      const py::Object py_y(PyFloat_FromDouble(pt.y()));
      const py::Object py_z(PyFloat_FromDouble(pt.z()));
      const py::Object py_srid(PyLong_FromLong(memgraph::storage::CrsToSrid(pt.crs()).value_of()));
      return py::Object::FromBorrow(py_mgp).CallMethod("Point3d", py_x, py_y, py_z, py_srid);
    }
    case MGP_VALUE_TYPE_ENUM: {
      if (!py_mgp) return nullptr;
      const auto &e = *value.enum_v;
      const py::Object py_type_name(
          PyUnicode_FromStringAndSize(e.type_name.c_str(), static_cast<Py_ssize_t>(e.type_name.size())));
      const py::Object py_value_name(
          PyUnicode_FromStringAndSize(e.value_name.c_str(), static_cast<Py_ssize_t>(e.value_name.size())));
      return py::Object::FromBorrow(py_mgp).CallMethod("Enum", py_type_name, py_value_name);
    }
  }
}
}  // namespace

mgp_value *PyObjectToMgpValue(PyObject *o, mgp_memory *memory) {
  auto py_seq_to_list = [memory](PyObject *seq, Py_ssize_t len, const auto &py_seq_get_item) {
    static_assert(std::numeric_limits<Py_ssize_t>::max() <= std::numeric_limits<size_t>::max());
    MgpUniquePtr<mgp_list> list{nullptr, &mgp_list_destroy};
    if (const auto err = CreateMgpObject(list, mgp_list_make_empty, len, memory);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error during making mgp_list"};
    }
    for (Py_ssize_t i = 0; i < len; ++i) {
      PyObject *e = py_seq_get_item(seq, i);
      mgp_value *v{nullptr};
      v = PyObjectToMgpValue(e, memory);
      const auto err = mgp_list_append(list.get(), v);
      mgp_value_destroy(v);
      if (err != mgp_error::MGP_ERROR_NO_ERROR) {
        if (err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
          throw std::bad_alloc{};
        }
        throw std::runtime_error{"Unexpected error during appending to mgp_list"};
      }
    }
    mgp_value *v{nullptr};
    if (const auto err = mgp_value_make_list(list.get(), &v); err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error during making mgp_value"};
    }
    static_cast<void>(list.release());
    return v;
  };

  // Import 'mgp' once for the lifetime of this conversion; is_mgp_instance is
  // called up to 6 times per value so re-importing each call is measurable.
  py::Object cached_mgp(nullptr);
  auto get_mgp_module = [&cached_mgp]() -> PyObject * {
    if (!cached_mgp) cached_mgp = py::Object(PyImport_ImportModule("mgp"));
    return cached_mgp.Ptr();
  };

  auto is_mgp_instance = [&get_mgp_module](PyObject *obj, const char *mgp_type_name) {
    PyObject *py_mgp = get_mgp_module();
    if (py_mgp == nullptr) {
      PyErr_Clear();
      // This way we skip conversions of types from user-facing 'mgp' module.
      return false;
    }
    py::Object const mgp_obj(py::Object::FromBorrow(py_mgp));
    auto mgp_type = mgp_obj.GetAttr(mgp_type_name);
    if (!mgp_type) {
      PyErr_Clear();
      std::stringstream ss;
      ss << "'mgp' module is missing '" << mgp_type_name << "' type";
      throw std::invalid_argument(ss.str());
    }
    int res = PyObject_IsInstance(obj, mgp_type.Ptr());
    if (res == -1) {
      PyErr_Clear();
      std::stringstream ss;
      ss << "Error when checking object is instance of 'mgp." << mgp_type_name << "' type";
      throw std::invalid_argument(ss.str());
    }
    return static_cast<bool>(res);
  };

  mgp_value *mgp_v{nullptr};
  mgp_error last_error{mgp_error::MGP_ERROR_NO_ERROR};

  if (o == Py_None) {
    last_error = mgp_value_make_null(memory, &mgp_v);
  } else if (PyBool_Check(o)) {
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-cstyle-cast) Py_True is defined with C-style cast
    last_error = mgp_value_make_bool(static_cast<int>(o == Py_True), memory, &mgp_v);
  } else if (PyLong_Check(o)) {
    int64_t value = PyLong_AsLong(o);
    if (PyErr_Occurred()) {
      PyErr_Clear();
      throw std::overflow_error("Python integer is out of range");
    }
    last_error = mgp_value_make_int(value, memory, &mgp_v);
  } else if (PyFloat_Check(o)) {
    last_error = mgp_value_make_double(PyFloat_AsDouble(o), memory, &mgp_v);
  } else if (PyUnicode_Check(o)) {  // NOLINT(hicpp-signed-bitwise)
    const char *s = PyUnicode_AsUTF8(o);
    if (!s) throw std::invalid_argument("Failed to decode Python string as UTF-8");
    last_error = mgp_value_make_string(s, memory, &mgp_v);
  } else if (PyList_Check(o)) {
    mgp_v = py_seq_to_list(o, PyList_Size(o), [](auto *list, const auto i) { return PyList_GetItem(list, i); });
  } else if (PyTuple_Check(o)) {
    mgp_v = py_seq_to_list(o, PyTuple_Size(o), [](auto *tuple, const auto i) { return PyTuple_GetItem(tuple, i); });
  } else if (PyDict_Check(o)) {  // NOLINT(hicpp-signed-bitwise)
    MgpUniquePtr<mgp_map> map{nullptr, mgp_map_destroy};
    const auto map_err = CreateMgpObject(map, mgp_map_make_empty, memory);

    if (map_err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    }
    if (map_err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error during creating mgp_map"};
    }

    PyObject *key{nullptr};
    PyObject *value{nullptr};
    Py_ssize_t pos{0};
    while (PyDict_Next(o, &pos, &key, &value)) {
      if (!PyUnicode_Check(key)) {
        throw std::invalid_argument("Dictionary keys must be strings");
      }

      const char *k = PyUnicode_AsUTF8(key);

      if (!k) {
        PyErr_Clear();
        throw std::invalid_argument("Failed to decode Python dict key as UTF-8");
      }

      MgpUniquePtr<mgp_value> v{PyObjectToMgpValue(value, memory), mgp_value_destroy};

      if (const auto err = mgp_map_insert(map.get(), k, v.get()); err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
        throw std::bad_alloc{};
      } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
        throw std::runtime_error{"Unexpected error during inserting an item to mgp_map"};
      }
    }

    if (const auto err = mgp_value_make_map(map.get(), &mgp_v); err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error during creating mgp_value"};
    }
    static_cast<void>(map.release());
  } else if (Py_TYPE(o) == PyEdgeType) {
    MgpUniquePtr<mgp_edge> e{nullptr, mgp_edge_destroy};
    // Copy the edge and pass the ownership to the created mgp_value.

    if (const auto err = CreateMgpObject(e, mgp_edge_copy, reinterpret_cast<PyEdge *>(o)->edge, memory);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error during copying mgp_edge"};
    }
    if (const auto err = mgp_value_make_edge(e.get(), &mgp_v); err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error during copying mgp_edge"};
    }
    static_cast<void>(e.release());
  } else if (Py_TYPE(o) == PyPathType) {
    MgpUniquePtr<mgp_path> p{nullptr, mgp_path_destroy};
    // Copy the edge and pass the ownership to the created mgp_value.

    if (const auto err = CreateMgpObject(p, mgp_path_copy, reinterpret_cast<PyPath *>(o)->path, memory);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error during copying mgp_path"};
    }
    if (const auto err = mgp_value_make_path(p.get(), &mgp_v); err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error during copying mgp_path"};
    }
    static_cast<void>(p.release());
  } else if (Py_TYPE(o) == PyVertexType) {
    MgpUniquePtr<mgp_vertex> v{nullptr, mgp_vertex_destroy};
    // Copy the edge and pass the ownership to the created mgp_value.

    if (const auto err = CreateMgpObject(v, mgp_vertex_copy, reinterpret_cast<PyVertex *>(o)->vertex, memory);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error during copying mgp_vertex"};
    }
    if (const auto err = mgp_value_make_vertex(v.get(), &mgp_v); err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error during copying mgp_vertex"};
    }
    static_cast<void>(v.release());
  } else if (is_mgp_instance(o, "Edge")) {
    py::Object edge(PyObject_GetAttrString(o, "_edge"));
    if (!edge) {
      PyErr_Clear();
      throw std::invalid_argument("'mgp.Edge' is missing '_edge' attribute");
    }
    return PyObjectToMgpValue(edge.Ptr(), memory);
  } else if (is_mgp_instance(o, "Vertex")) {
    py::Object vertex(PyObject_GetAttrString(o, "_vertex"));
    if (!vertex) {
      PyErr_Clear();
      throw std::invalid_argument("'mgp.Vertex' is missing '_vertex' attribute");
    }
    return PyObjectToMgpValue(vertex.Ptr(), memory);
  } else if (is_mgp_instance(o, "Path")) {
    py::Object path(PyObject_GetAttrString(o, "_path"));
    if (!path) {
      PyErr_Clear();
      throw std::invalid_argument("'mgp.Path' is missing '_path' attribute");
    }
    return PyObjectToMgpValue(path.Ptr(), memory);
  } else if (IsDateExact(o)) {
    mgp_date_parameters parameters{
        .year = GetIntAttr(o, "year"), .month = GetIntAttr(o, "month"), .day = GetIntAttr(o, "day")};
    MgpUniquePtr<mgp_date> date{nullptr, mgp_date_destroy};

    if (const auto err = CreateMgpObject(date, mgp_date_from_parameters, &parameters, memory);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error while creating mgp_date"};
    }
    if (const auto err = mgp_value_make_date(date.get(), &mgp_v); err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error while creating mgp_value"};
    }
    static_cast<void>(date.release());
  } else if (IsTimeExact(o)) {
    const int microsecond = GetIntAttr(o, "microsecond");
    mgp_local_time_parameters parameters{.hour = GetIntAttr(o, "hour"),
                                         .minute = GetIntAttr(o, "minute"),
                                         .second = GetIntAttr(o, "second"),
                                         .millisecond = microsecond / 1000,
                                         .microsecond = microsecond % 1000};
    MgpUniquePtr<mgp_local_time> local_time{nullptr, mgp_local_time_destroy};

    if (const auto err = CreateMgpObject(local_time, mgp_local_time_from_parameters, &parameters, memory);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error while creating mgp_local_time"};
    }
    if (const auto err = mgp_value_make_local_time(local_time.get(), &mgp_v);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error while creating mgp_value"};
    }
    static_cast<void>(local_time.release());
  } else if (IsDateTimeExact(o)) {
    mgp_date_parameters date_parameters{
        .year = GetIntAttr(o, "year"), .month = GetIntAttr(o, "month"), .day = GetIntAttr(o, "day")};
    const int dt_microsecond = GetIntAttr(o, "microsecond");
    mgp_local_time_parameters local_time_parameters{.hour = GetIntAttr(o, "hour"),
                                                    .minute = GetIntAttr(o, "minute"),
                                                    .second = GetIntAttr(o, "second"),
                                                    .millisecond = dt_microsecond / 1000,
                                                    .microsecond = dt_microsecond % 1000};

    if (const py::Object tzinfo(GetTzInfo(o)); tzinfo) {
      py::Object const offset(PyObject_CallMethod(tzinfo.Ptr(), "utcoffset", "O", o));
      if (!offset) {
        throw std::runtime_error{"Cannot read timezone offset"};
      }

      constexpr int SECONDS_PER_DAY = 86'400;
      constexpr int SECONDS_PER_MINUTE = 60;
      auto const offset_days = static_cast<int32_t>(GetIntAttr(offset.Ptr(), "days"));
      auto const offset_seconds = static_cast<int32_t>(GetIntAttr(offset.Ptr(), "seconds"));

      // Convert total offset to minutes
      int32_t const total_offset_seconds = offset_days * SECONDS_PER_DAY + offset_seconds;
      int32_t const offset_minutes = total_offset_seconds / SECONDS_PER_MINUTE;

      mgp_zoned_date_time_parameters parameters{
          &date_parameters, &local_time_parameters, {.offset_in_minutes = offset_minutes}, 0};

      MgpUniquePtr<mgp_zoned_date_time> zoned_date_time{nullptr, mgp_zoned_date_time_destroy};

      if (const auto err = CreateMgpObject(zoned_date_time, mgp_zoned_date_time_from_parameters, &parameters, memory);
          err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
        throw std::bad_alloc{};
      } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
        throw std::runtime_error{"Unexpected error while creating mgp_zoned_date_time"};
      }
      if (const auto err = mgp_value_make_zoned_date_time(zoned_date_time.get(), &mgp_v);
          err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
        throw std::bad_alloc{};
      } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
        throw std::runtime_error{"Unexpected error while creating mgp_value"};
      }
      [[maybe_unused]] auto *ptr = zoned_date_time.release();
    } else {
      mgp_local_date_time_parameters parameters{&date_parameters, &local_time_parameters};

      MgpUniquePtr<mgp_local_date_time> local_date_time{nullptr, mgp_local_date_time_destroy};

      if (const auto err = CreateMgpObject(local_date_time, mgp_local_date_time_from_parameters, &parameters, memory);
          err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
        throw std::bad_alloc{};
      } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
        throw std::runtime_error{"Unexpected error while creating mgp_local_date_time"};
      }
      if (const auto err = mgp_value_make_local_date_time(local_date_time.get(), &mgp_v);
          err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
        throw std::bad_alloc{};
      } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
        throw std::runtime_error{"Unexpected error while creating mgp_value"};
      }
      [[maybe_unused]] auto *ptr = local_date_time.release();
    }
  } else if (IsDeltaExact(o)) {
    static constexpr int64_t microseconds_in_days =
        static_cast<std::chrono::microseconds>(std::chrono::days{1}).count();
    const auto days = GetIntAttr(o, "days");
    auto microseconds = (std::abs(days) * microseconds_in_days) +
                        (static_cast<int64_t>(GetIntAttr(o, "seconds")) * kMicrosecondsInSecond) +
                        GetIntAttr(o, "microseconds");
    microseconds *= days < 0 ? -1 : 1;

    MgpUniquePtr<mgp_duration> duration{nullptr, mgp_duration_destroy};

    if (const auto err = CreateMgpObject(duration, mgp_duration_from_microseconds, microseconds, memory);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error while creating mgp_duration"};
    }
    if (const auto err = mgp_value_make_duration(duration.get(), &mgp_v);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error while creating mgp_value"};
    }
    static_cast<void>(duration.release());  // NOLINT(bugprone-unused-return-value)
  } else if (is_mgp_instance(o, "Point2d")) {
    const py::Object py_x(PyObject_GetAttrString(o, "x"));
    const py::Object py_y(PyObject_GetAttrString(o, "y"));
    const py::Object py_srid(PyObject_GetAttrString(o, "srid"));
    if (!py_x || !py_y || !py_srid) {
      PyErr_Clear();
      throw std::invalid_argument("'mgp.Point2d' is missing x, y, or srid attribute");
    }
    const double x = PyFloat_AsDouble(py_x.Ptr());
    const double y = PyFloat_AsDouble(py_y.Ptr());
    const long srid_long = PyLong_AsLong(py_srid.Ptr());
    if (PyErr_Occurred()) {
      PyErr_Clear();
      throw std::invalid_argument("'mgp.Point2d' has invalid x, y, or srid value");
    }
    if (srid_long < 0 || std::cmp_greater(srid_long, std::numeric_limits<uint16_t>::max())) {
      throw std::invalid_argument("'mgp.Point2d' srid must be between 0 and 65535");
    }
    auto srid = static_cast<uint16_t>(srid_long);
    MgpUniquePtr<mgp_point_2d> mgp_pt{nullptr, mgp_point_2d_destroy};
    if (const auto err = CreateMgpObject(mgp_pt, mgp_point_2d_make, x, y, srid, memory);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error while creating mgp_point_2d"};
    }
    if (const auto err = mgp_value_make_point_2d(mgp_pt.get(), &mgp_v);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error while creating mgp_value from Point2d"};
    }
    static_cast<void>(mgp_pt.release());  // NOLINT(bugprone-unused-return-value)
  } else if (is_mgp_instance(o, "Point3d")) {
    const py::Object py_x(PyObject_GetAttrString(o, "x"));
    const py::Object py_y(PyObject_GetAttrString(o, "y"));
    const py::Object py_z(PyObject_GetAttrString(o, "z"));
    const py::Object py_srid(PyObject_GetAttrString(o, "srid"));
    if (!py_x || !py_y || !py_z || !py_srid) {
      PyErr_Clear();
      throw std::invalid_argument("'mgp.Point3d' is missing x, y, z, or srid attribute");
    }
    const double x = PyFloat_AsDouble(py_x.Ptr());
    const double y = PyFloat_AsDouble(py_y.Ptr());
    const double z = PyFloat_AsDouble(py_z.Ptr());
    const long srid_long = PyLong_AsLong(py_srid.Ptr());
    if (PyErr_Occurred()) {
      PyErr_Clear();
      throw std::invalid_argument("'mgp.Point3d' has invalid x, y, z, or srid value");
    }
    if (srid_long < 0 || std::cmp_greater(srid_long, std::numeric_limits<uint16_t>::max())) {
      throw std::invalid_argument("'mgp.Point3d' srid must be between 0 and 65535");
    }
    auto srid = static_cast<uint16_t>(srid_long);
    MgpUniquePtr<mgp_point_3d> mgp_pt{nullptr, mgp_point_3d_destroy};
    if (const auto err = CreateMgpObject(mgp_pt, mgp_point_3d_make, x, y, z, srid, memory);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error while creating mgp_point_3d"};
    }
    if (const auto err = mgp_value_make_point_3d(mgp_pt.get(), &mgp_v);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error while creating mgp_value from Point3d"};
    }
    static_cast<void>(mgp_pt.release());  // NOLINT(bugprone-unused-return-value)
  } else if (is_mgp_instance(o, "Enum")) {
    const py::Object py_type_name(PyObject_GetAttrString(o, "type_name"));
    const py::Object py_value_name(PyObject_GetAttrString(o, "value_name"));
    if (!py_type_name || !py_value_name) {
      PyErr_Clear();
      throw std::invalid_argument("'mgp.Enum' is missing type_name or value_name attribute");
    }
    const char *type_name = PyUnicode_AsUTF8(py_type_name.Ptr());
    const char *value_name = PyUnicode_AsUTF8(py_value_name.Ptr());
    if (!type_name || !value_name) {
      PyErr_Clear();
      throw std::invalid_argument("'mgp.Enum' type_name and value_name must be strings");
    }
    MgpUniquePtr<mgp_enum> mgp_e{nullptr, mgp_enum_destroy};
    if (const auto err = CreateMgpObject(mgp_e, mgp_enum_make, type_name, value_name, memory);
        err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error while creating mgp_enum"};
    }
    if (const auto err = mgp_value_make_enum(mgp_e.get(), &mgp_v); err == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
      throw std::bad_alloc{};
    } else if (err != mgp_error::MGP_ERROR_NO_ERROR) {
      throw std::runtime_error{"Unexpected error while creating mgp_value from Enum"};
    }
    static_cast<void>(mgp_e.release());  // NOLINT(bugprone-unused-return-value)
  } else {
    throw std::invalid_argument("Unsupported PyObject conversion");
  }

  if (last_error == mgp_error::MGP_ERROR_UNABLE_TO_ALLOCATE) {
    throw std::bad_alloc{};
  }
  if (last_error != mgp_error::MGP_ERROR_NO_ERROR) {
    throw std::runtime_error{"Unexpected error while creating mgp_value"};
  }

  return mgp_v;
}

PyObject *PyGraphCreateEdge(PyGraph *self, PyObject *args) {
  MG_ASSERT(PyGraphIsValidImpl(*self));
  MG_ASSERT(self->memory);
  PyVertex *from{nullptr};
  PyVertex *to{nullptr};
  const char *edge_type{nullptr};
  if (!PyArg_ParseTuple(args, "O!O!s", PyVertexType, &from, PyVertexType, &to, &edge_type)) {
    return nullptr;
  }
  MgpUniquePtr<mgp_edge> new_edge{nullptr, mgp_edge_destroy};
  if (RaiseExceptionFromErrorCode(CreateMgpObject(new_edge,
                                                  mgp_graph_create_edge,
                                                  self->graph,
                                                  from->vertex,
                                                  to->vertex,
                                                  mgp_edge_type{edge_type},
                                                  self->memory))) {
    return nullptr;
  }
  auto *py_edge = MakePyEdgeWithoutCopy(*new_edge, self);
  if (py_edge != nullptr) {
    static_cast<void>(new_edge.release());
  }
  return py_edge;
}

PyObject *PyGraphDeleteVertex(PyGraph *self, PyObject *args) {
  MG_ASSERT(PyGraphIsValidImpl(*self));
  MG_ASSERT(self->memory);
  PyVertex *vertex{nullptr};
  if (!PyArg_ParseTuple(args, "O!", PyVertexType, &vertex)) {
    return nullptr;
  }
  if (RaiseExceptionFromErrorCode(mgp_graph_delete_vertex(self->graph, vertex->vertex))) {
    return nullptr;
  }
  Py_RETURN_NONE;
}

PyObject *PyGraphDetachDeleteVertex(PyGraph *self, PyObject *args) {
  MG_ASSERT(PyGraphIsValidImpl(*self));
  MG_ASSERT(self->memory);
  PyVertex *vertex{nullptr};
  if (!PyArg_ParseTuple(args, "O!", PyVertexType, &vertex)) {
    return nullptr;
  }
  if (RaiseExceptionFromErrorCode(mgp_graph_detach_delete_vertex(self->graph, vertex->vertex))) {
    return nullptr;
  }
  Py_RETURN_NONE;
}

PyObject *PyGraphDeleteEdge(PyGraph *self, PyObject *args) {
  MG_ASSERT(PyGraphIsValidImpl(*self));
  MG_ASSERT(self->memory);
  PyEdge *edge{nullptr};
  if (!PyArg_ParseTuple(args, "O!", PyEdgeType, &edge)) {
    return nullptr;
  }
  if (RaiseExceptionFromErrorCode(mgp_graph_delete_edge(self->graph, edge->edge))) {
    return nullptr;
  }
  Py_RETURN_NONE;
}

}  // namespace memgraph::query::procedure
