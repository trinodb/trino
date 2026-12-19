# Design documents

These documents describe the motivation, contracts, and tradeoffs behind substantial
changes to Trino. They link to the user and developer documentation for contracts
defined there rather than repeating them.

- [Evaluation semantics for optimizations](evaluation-semantics.md): which failures a
  rewrite may drop and which it must preserve.
- [Function preimages](function-preimages.md): shared function semantics for comparison
  rewriting, domain extraction, and dynamic filtering.
