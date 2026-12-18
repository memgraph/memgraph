// `value` names a label, a property key and an edge type at once, which no other recorded dataset does.
// One name-id space serves all three, so this is the case that tells apart a reader which keeps the kind
// from one which does not. `only_prop` and `only_label` are each one kind alone, so a reader that answers
// for a name under the wrong kind is visible too.
CREATE INDEX ON :__mg_vertex__(__mg_id__);
CREATE (:__mg_vertex__:`value` {__mg_id__: 0, `value`: 1, `only_prop`: "p"});
CREATE (:__mg_vertex__:`value` {__mg_id__: 1, `value`: 2});
CREATE (:__mg_vertex__:`only_label` {__mg_id__: 2});
MATCH (u:__mg_vertex__ {__mg_id__: 0}), (v:__mg_vertex__ {__mg_id__: 1}) CREATE (u)-[:`value` {`value`: 3}]->(v);
DROP INDEX ON :__mg_vertex__(__mg_id__);
MATCH (u) REMOVE u:__mg_vertex__, u.__mg_id__;
