CREATE (a:Node {id: 'a', name: 'A'}), (b:Node {id: 'b', name: 'B'}) CREATE (a)-[:REL {id: 'r', w: 1}]->(b), (a)-[:OTHER]->(b);
MATCH (a:Node {id: 'a'})-[r:REL]->(b:Node {id: 'b'}) CALL refactor.clone_subgraph([a, b], [r, r], {skipProperties: ['id']}) YIELD output RETURN output;
