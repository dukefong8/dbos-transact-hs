# Port new commits from Rust (enterprise deferred) — figure-it-out todolist

Playbook: figure-it-out (large multi-commit port, no single narrower playbook fits)

- [x] 0. Read the Principles section of poteto-mode SKILL.md
- [x] Phase A Frame: definition of done as falsifiable predicate, scope quantified, rigor level biased high
- [x] Phase B Design the workflow: atomic independently-landable units, riskiest-unknown-first, scaffold and verification before features
- [x] Phase C Unit 1 (#169): list only live work for status-less queue listings, read default topic back as None — failing test first, then fix, watcher green
- [x] Phase C Unit 2 (#168): keep workflow queue through cancel/resume/rewind/fork, ResumeOptions gains partition key, empty refusals, sweep key guard — one change, watcher green, suite green
- [x] Phase C Unit 3 (#170): serialize shared-budget claims on advisory lock, ClaimLock stops, isolation pin, dialect cache, Dequeued shape — architect shape first, then implement, race test green
- [x] Phase C Unit 4 (#171): refuse sharded schema — vendor runner.rs + probe in verify, ceiling still 125
- [ ] Phase C Unit 5 (#163): rename Connection to DbConnection — mechanical sweep with exclusions, build green
- [x] Phase C Unit 6 (N/A notes): #160 demo move N/A, in-tree demos are facade-gated by design; #164 CI plus cache N/A, no CI or Cockroach harness in Haskell; #165 test hooks N/A, no hook registry and sims drive the engine directly: #160 demo move, #164 CI/cache, #165 test hooks — documented N/A with evidence, no code
- [x] Phase D Keep the audit trail: one row per unit in .audit/port-new-commits.tsv
- [x] Phase E Verify and hand back: full suite green + psql read-back + oracle read-only comparison, encode lessons

Deferred: #162 enterprise conductor + #172 rename + #163 Connection rename — out of scope per user, no files touched.
Dirty baseline carried: Checkpoint.hs, Step.hs, DatasourceCases.hs formatting only.
