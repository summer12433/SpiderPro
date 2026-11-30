'use strict';

// Deterministic, no-side-effect Node.js example. It does not use fetch,
// timers that depend on wall-clock time, files, credentials, or child
// processes.
process.stdout.write('node-example:stdout\n');
process.stderr.write('node-example:stderr\n');
