# Design documents

These documents describe the motivation, contracts, and tradeoffs behind substantial
changes to Trino. They link to the user and developer documentation for contracts
defined there rather than repeating them.

- [Function preimages](function-preimages.md): shared function semantics for comparison
  rewriting, domain extraction, and dynamic filtering.
- [Relational predicate pushdown](predicate-pushdown.md): iterative rules that move filters
  toward the rows they constrain and infer restrictions from relational facts.
