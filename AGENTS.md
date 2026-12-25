# AGENTS.md

- Open pull requests against `main`.
- Use Java 17. Run `./gradlew test` before pushing.
- For changes to joins or sorting, also start `./gradlew run` and run `scripts/smoke-test.py` and `scripts/join-sort-bruteforce.py` against it.
- Read the contributor notes at the end of `docs/how-it-works.md` before changing how sets are collected or sent.
- To release, set `pluginVersion` in `gradle.properties`, merge, then push a matching tag such as `v0.1.0` on `main`. Update the install link in the README once the release is published.
- Use made-up data in tests and examples.
