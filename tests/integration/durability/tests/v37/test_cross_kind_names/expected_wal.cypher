CREATE (:__mg_vertex__:`value` {__mg_id__: 0, `value`: 1, `only_prop`: "p"});
CREATE (:__mg_vertex__:`value` {__mg_id__: 1, `value`: 2});
CREATE (:__mg_vertex__:`only_label` {__mg_id__: 2});
CREATE INDEX ON :__mg_vertex__(__mg_id__);
MATCH (u:__mg_vertex__), (v:__mg_vertex__) WHERE u.__mg_id__ = 0 AND v.__mg_id__ = 1 CREATE (u)-[:`value` {`value`: 3}]->(v);
DROP INDEX ON :__mg_vertex__(__mg_id__);
MATCH (u) REMOVE u:__mg_vertex__, u.__mg_id__;
