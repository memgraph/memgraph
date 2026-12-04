# The graphs an algorithm was least likely to have been tried on

`sweep.py` calls every read-only MAGE procedure that needs no arguments against
an empty graph, a single node, several nodes with no edges, one node with a
self-loop, and two disconnected pieces. A graph with one edge goes last as the
control.

```bash
python3 sweep.py bolt://localhost:7687
```

## What it judges

A procedure may rightly decline these graphs. A cyclic graph has no topological
order, and saying so is the answer. Two other outcomes are not:

- **A result field refuses the value.** The procedure computed an answer and
  could not return it, because a whole number and a fraction are the same
  quantity to everything except the field's declared type. This fails the
  sweep.
- **A raw interpreter traceback.** The caller is told nothing they can act on.
  The procedures already doing this are listed in the script, so one more
  joining them fails the sweep while the existing ones do not.

A server that stops answering fails immediately, naming the procedure and the
graph.

## Why the control matters

Without it no outcome has a meaning. A procedure that answers nothing for every
graph including the control is saying something about itself rather than about
degenerate graphs, and the sweep ignores it for that reason.

## Keeping the traceback list honest

When a procedure is fixed, the sweep says to take it off the list rather than
failing. Leaving a fixed procedure on the list would hide the next regression in
it.
