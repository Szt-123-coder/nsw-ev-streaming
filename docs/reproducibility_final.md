# Final reproducibility and byte policy (2026-11-01)

The instructor generator is pinned to LF bytes via .gitattributes. Its SHA-256
is 5db5579ff135b8d137dde2b44d630747e8be2351b3560614a6444f88c6a39167,
matching data/generated/generation_manifest.json. Normalizing its CRLF checkout
to LF changed no program text or algorithm.

Plain JSON written by generation.common.write_json and uncompressed JSONL
written by write_events now use explicit LF newlines on all platforms.
data/events/demo_events.jsonl and message_examples.json are stored with LF;
.gitattributes preserves those bytes on checkout. Event IDs and parsed payloads
are unchanged. The acceptance and presentation replay files are unchanged.

A fresh Windows prepare/generate/events rebuild using the bundled AEMO cache
matched all ten selected artifacts byte-for-byte: three prepared CSVs, four
generated CSVs, the full gzipped event stream, demo JSONL and message examples.
See validation/reproducibility_final_20261101/summary.json for the list, hashes,
Python/platform and scope. This does not claim a new macOS or Linux execution.

Historical publisher and regeneration evidence retains the exact hashes of the
files used in those runs. Some historical hashes refer to the earlier CRLF
versions of the demo JSONL and message examples. They must not be rewritten to
pretend those earlier runs used the new bytes. For the current submission,
SUBMISSION_MANIFEST.json identifies each packaged file's current exact bytes;
generation_manifest.json identifies the instructor script and generated CSVs.

## Independent macOS follow-up

On 1 November 2026 an independent prepare/generate/events run on macOS matched
the same ten selected files byte for byte, using the bundled AEMO cache. The
application environment already existed and matched the declared dependency
versions; it was not a fresh installation. See
`validation/final_review_20261101_macos/regeneration_comparison.json` and
`scope.json`. This extends, rather than rewrites, the original Windows evidence.


## Later clean-environment follow-up

The rubric-directed revision created a new macOS virtual environment, installed
requirements-local.txt successfully, passed all 72 final tests and reproduced
the same ten selected artifacts byte-for-byte. The package list and test output
are in validation/full_stream_final_20261101/; exact reproduction hashes are in
validation/clean_environment_regeneration_20261101/summary.json. This later check
does not rewrite the earlier existing-environment or Windows evidence.
