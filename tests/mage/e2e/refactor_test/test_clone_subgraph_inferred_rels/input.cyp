CREATE (a:Node {id: 'a', name: 'A'}), (b:Node {id: 'b', name: 'B'}), (c:Node {id: 'c', name: 'C'}) CREATE (a)-[:REL {id: 'r', w: 1}]->(b), (a)-[:OUT]->(c);
MATCH (a:Node {id: 'a'}) MATCH (b:Node {id: 'b'}) CALL refactor.clone_subgraph([a, b], [], {skipProperties: ['id']}) YIELD output RETURN output;
