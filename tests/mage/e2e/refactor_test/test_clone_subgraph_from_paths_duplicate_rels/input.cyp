CREATE (a:Node {id: 'a', name: 'A'})-[:REL {id: 'r', w: 1}]->(b:Node {id: 'b', name: 'B'});
MATCH p = (:Node {id: 'a'})-[:REL]->() CALL refactor.clone_subgraph_from_paths([p, p], {skipProperties: ['id']}) YIELD output RETURN output;
