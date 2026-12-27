import { DatabaseSync } from 'node:sqlite';

// The gateway runs the migrations. This adapter matches psql -qAt for fixture checks.
const [, , path, sql] = process.argv;
if (!path || !sql) throw new Error('Expected a fixture database path and SQL statement');
const db = new DatabaseSync(path);
try {
  if (/^\s*SELECT\b/i.test(sql)) {
    for (const row of db.prepare(sql).iterate()) console.log(Object.values(row).join('|'));
  } else {
    db.exec(sql);
  }
} finally {
  db.close();
}
