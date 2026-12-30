# Release notes

One file per version: `v<version>.md`, with a `# Release v<version>` title, the date, a `## Description` of what changed for whoever uses Nodes, and the `## Commits`.

To release a version:

1. In a pull request, set `version` in `composer.json` and `nodes::$__version` in `src/nodes.php` to the new version.
2. Add `releases/v<version>.md` to the same pull request.
3. Merge it into `master` once the tests and PHPStan pass. The Release workflow then publishes the GitHub release `v<version>`, with that note and the source archive. It stops if the note is missing or the two versions differ.
