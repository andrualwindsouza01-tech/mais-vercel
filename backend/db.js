const { AsyncLocalStorage } = require('node:async_hooks');
const fs = require('node:fs');
const path = require('node:path');

const txStorage = new AsyncLocalStorage();

const isVercel = Boolean(process.env.VERCEL || process.env.VERCEL_ENV);
const databaseUrl = (
  process.env.DATABASE_URL ||
  process.env.POSTGRES_URL ||
  process.env.POSTGRES_URL_NON_POOLING ||
  ''
).trim();
const isPostgres = Boolean(databaseUrl && /^postgres(ql)?:\/\//i.test(databaseUrl));
const dialect = isPostgres ? 'postgres' : 'sqlite';
const defaultSqlitePath = isVercel
  ? path.join('/tmp', 'namma-kalike.sqlite')
  : path.join(__dirname, 'data', 'namma-kalike.sqlite');
const databasePath = path.resolve(process.env.DATABASE_PATH || defaultSqlitePath);
const uploadsDir = path.join(
  isPostgres ? (isVercel ? '/tmp' : path.join(__dirname, 'data')) : path.dirname(databasePath),
  'uploads'
);

try {
  fs.mkdirSync(uploadsDir, { recursive: true });
} catch (err) {
  console.warn(`[db] Could not create uploads dir ${uploadsDir}: ${err.message}`);
}

let pgPool = null;
let sqliteDb = null;
let sqliteDriver = null;
let schemaInitialized = false;

function cleanSqlParams(params = []) {
  return params.map((value) => {
    if (value === undefined) return null;
    if (typeof value === 'boolean') return value ? 1 : 0;
    return value;
  });
}

function persistSqlJs() {
  if (sqliteDriver !== 'sql.js' || !sqliteDb) return;
  try {
    const data = sqliteDb.export();
    fs.mkdirSync(path.dirname(databasePath), { recursive: true });
    fs.writeFileSync(databasePath, Buffer.from(data));
  } catch (err) {
    console.warn(`[db] Could not persist sql.js snapshot to ${databasePath}: ${err.message}`);
  }
}

function convertPlaceholders(sql) {
  let out = '';
  let idx = 0;
  let inSingle = false;
  let inDouble = false;
  for (let i = 0; i < sql.length; i += 1) {
    const ch = sql[i];
    if (ch === "'" && !inDouble) {
      out += ch;
      if (inSingle && sql[i + 1] === "'") {
        out += "'";
        i += 1;
      } else {
        inSingle = !inSingle;
      }
      continue;
    }
    if (ch === '"' && !inSingle) {
      inDouble = !inDouble;
      out += ch;
      continue;
    }
    if (ch === '?' && !inSingle && !inDouble) {
      idx += 1;
      out += `$${idx}`;
      continue;
    }
    out += ch;
  }
  return out;
}

function resolvePgSsl(urlStr) {
  const mode = (process.env.PGSSLMODE || '').trim().toLowerCase();
  if (mode === 'disable' || mode === 'false') return false;
  if (mode === 'require' || mode === 'true') return { rejectUnauthorized: false };
  if (/sslmode=disable/i.test(urlStr)) return false;
  if (/sslmode=(require|verify-ca|verify-full)/i.test(urlStr)) return { rejectUnauthorized: false };
  try {
    const parsed = new URL(urlStr);
    const localHosts = new Set(['localhost', '127.0.0.1', '::1', 'db', 'postgres']);
    if (!localHosts.has(parsed.hostname)) {
      return { rejectUnauthorized: false };
    }
  } catch {
    // ignore URL parse error
  }
  return false;
}

async function openSqlite() {
  if (sqliteDb) return sqliteDb;
  const parentDir = path.dirname(databasePath);
  fs.mkdirSync(parentDir, { recursive: true });

  try {
    const Database = require('better-sqlite3');
    const instance = new Database(databasePath);
    instance.pragma('busy_timeout = 5000');
    instance.pragma('foreign_keys = ON');

    const desiredMode = (process.env.SQLITE_JOURNAL_MODE || 'WAL').trim().toUpperCase();
    try {
      instance.pragma(`journal_mode = ${desiredMode}`);
      instance.pragma(desiredMode === 'WAL' ? 'synchronous = NORMAL' : 'synchronous = FULL');
    } catch (err) {
      console.warn(`[db] SQLite journal_mode=${desiredMode} failed (${err.message}); falling back to DELETE mode for network/restricted filesystem compatibility.`);
      instance.pragma('journal_mode = DELETE');
      instance.pragma('synchronous = FULL');
    }

    sqliteDriver = 'better-sqlite3';
    sqliteDb = instance;
    return sqliteDb;
  } catch (nativeErr) {
    let initSqlJs;
    try {
      initSqlJs = require('sql.js');
    } catch (wasmErr) {
      throw new Error(
        `No SQLite driver available (better-sqlite3: ${nativeErr.message}; sql.js: ${wasmErr.message}). Set DATABASE_URL to a PostgreSQL connection string or install dependencies.`
      );
    }

    const wasmPath = require.resolve('sql.js/dist/sql-wasm.wasm');
    const wasmBinary = fs.readFileSync(wasmPath);
    const SQL = await initSqlJs({ wasmBinary });
    const initialData = fs.existsSync(databasePath) ? fs.readFileSync(databasePath) : null;
    const instance = initialData ? new SQL.Database(initialData) : new SQL.Database();
    instance.exec('PRAGMA foreign_keys = ON;');
    sqliteDriver = 'sql.js';
    sqliteDb = instance;
    console.warn(`[db] Using pure-JS sql.js SQLite fallback at ${databasePath} (better-sqlite3 unavailable: ${nativeErr.message}).`);
    return sqliteDb;
  }
}

async function openPostgres() {
  if (pgPool) return pgPool;
  const { Pool } = require('pg');
  const pool = new Pool({
    connectionString: databaseUrl,
    ssl: resolvePgSsl(databaseUrl),
    max: Number(process.env.PG_POOL_MAX || (isVercel ? 3 : 10)),
    idleTimeoutMillis: isVercel ? 10_000 : 30_000,
    connectionTimeoutMillis: 10_000,
  });
  pool.on('error', (err) => {
    console.warn(`[db] Idle PostgreSQL client error: ${err.message}`);
  });

  // Retry initial connection briefly for cold external/container database startups
  let lastErr;
  for (let attempt = 1; attempt <= 5; attempt += 1) {
    try {
      await pool.query('SELECT 1');
      pgPool = pool;
      return pgPool;
    } catch (err) {
      lastErr = err;
      console.warn(`[db] PostgreSQL connection attempt ${attempt}/5 failed: ${err.message}`);
      if (attempt < 5) {
        await new Promise((r) => setTimeout(r, attempt * 1000));
      }
    }
  }
  await pool.end().catch(() => {});
  throw new Error(`Unable to connect to PostgreSQL database: ${lastErr?.message}`);
}

async function get(sql, params = []) {
  if (isPostgres) {
    const client = txStorage.getStore() || pgPool;
    const res = await client.query(convertPlaceholders(sql), params);
    return res.rows[0] || undefined;
  }
  if (sqliteDriver === 'sql.js') {
    const stmt = sqliteDb.prepare(sql);
    try {
      if (params.length) stmt.bind(cleanSqlParams(params));
      return stmt.step() ? stmt.getAsObject() : undefined;
    } finally {
      stmt.free();
    }
  }
  return sqliteDb.prepare(sql).get(...params);
}

async function all(sql, params = []) {
  if (isPostgres) {
    const client = txStorage.getStore() || pgPool;
    const res = await client.query(convertPlaceholders(sql), params);
    return res.rows;
  }
  if (sqliteDriver === 'sql.js') {
    const stmt = sqliteDb.prepare(sql);
    try {
      if (params.length) stmt.bind(cleanSqlParams(params));
      const rows = [];
      while (stmt.step()) rows.push(stmt.getAsObject());
      return rows;
    } finally {
      stmt.free();
    }
  }
  return sqliteDb.prepare(sql).all(...params);
}

async function run(sql, params = []) {
  if (isPostgres) {
    const client = txStorage.getStore() || pgPool;
    const res = await client.query(convertPlaceholders(sql), params);
    return {
      changes: res.rowCount || 0,
      lastInsertRowid: res.rows?.[0]?.id ?? null,
    };
  }
  if (sqliteDriver === 'sql.js') {
    sqliteDb.run(sql, params.length ? cleanSqlParams(params) : undefined);
    const changes = sqliteDb.getRowsModified();
    let lastInsertRowid = null;
    if (/^\s*INSERT\b/i.test(sql)) {
      const stmt = sqliteDb.prepare('SELECT last_insert_rowid() AS id');
      try {
        if (stmt.step()) lastInsertRowid = Number(stmt.getAsObject().id);
      } finally {
        stmt.free();
      }
    }
    if (!txStorage.getStore() && !/^\s*(SELECT|PRAGMA)\b/i.test(sql)) {
      persistSqlJs();
    }
    return { changes, lastInsertRowid };
  }
  const info = sqliteDb.prepare(sql).run(...params);
  return {
    changes: info.changes,
    lastInsertRowid: Number(info.lastInsertRowid),
  };
}

async function insert(sql, params = []) {
  if (isPostgres) {
    const hasReturning = /\bRETURNING\b/i.test(sql);
    const pgSql = hasReturning ? sql : `${sql.replace(/;\s*$/, '')} RETURNING id`;
    return run(pgSql, params);
  }
  return run(sql, params);
}

async function exec(sql) {
  if (isPostgres) {
    const client = txStorage.getStore() || pgPool;
    await client.query(sql);
    return;
  }
  sqliteDb.exec(sql);
  if (sqliteDriver === 'sql.js' && !txStorage.getStore()) {
    persistSqlJs();
  }
}

async function transaction(fn) {
  if (isPostgres) {
    if (txStorage.getStore()) return fn();
    const client = await pgPool.connect();
    try {
      await client.query('BEGIN');
      const result = await txStorage.run(client, fn);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }
  if (txStorage.getStore()) return fn();
  sqliteDb.exec('BEGIN IMMEDIATE');
  try {
    const result = await txStorage.run(sqliteDb, fn);
    sqliteDb.exec('COMMIT');
    if (sqliteDriver === 'sql.js') persistSqlJs();
    return result;
  } catch (err) {
    try {
      sqliteDb.exec('ROLLBACK');
    } catch {
      // already rolled back
    }
    throw err;
  }
}

async function ensureColumn(table, column, definition) {
  if (isPostgres) {
    await exec(`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS ${column} ${definition}`);
    return;
  }
  const cols = await all(`PRAGMA table_info(${table})`);
  if (!cols.some((c) => c.name === column)) {
    await exec(`ALTER TABLE ${table} ADD COLUMN ${column} ${definition}`);
  }
}

async function initSchema() {
  const idPk = isPostgres ? 'SERIAL PRIMARY KEY' : 'INTEGER PRIMARY KEY AUTOINCREMENT';
  const nowDefault = "TEXT NOT NULL DEFAULT ''";
  const nowIso = new Date().toISOString();

  await exec(`
    CREATE TABLE IF NOT EXISTS accounts (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL,
      role TEXT NOT NULL,
      password_hash TEXT NOT NULL,
      degree_level TEXT,
      faculty TEXT,
      faculty_code TEXT,
      email TEXT,
      program TEXT,
      student_number TEXT,
      enrollment_status TEXT,
      admission_year INTEGER,
      staff_number TEXT,
      title TEXT,
      assigned_subjects TEXT NOT NULL DEFAULT '[]',
      created_at ${nowDefault},
      active INTEGER NOT NULL DEFAULT 1
    );

    CREATE TABLE IF NOT EXISTS curriculum_courses (
      course_id TEXT PRIMARY KEY,
      code TEXT NOT NULL UNIQUE,
      name TEXT NOT NULL,
      degree_level TEXT NOT NULL CHECK (degree_level IN ('bachelor', 'master')),
      faculty_code TEXT NOT NULL,
      faculty TEXT NOT NULL,
      semester INTEGER NOT NULL,
      position INTEGER NOT NULL,
      UNIQUE (degree_level, faculty_code, semester, position)
    );

    CREATE TABLE IF NOT EXISTS lecturer_course_assignments (
      course_id TEXT PRIMARY KEY REFERENCES curriculum_courses(course_id),
      lecturer_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      assigned_at ${nowDefault}
    );

    CREATE TABLE IF NOT EXISTS attendance (
      id ${idPk},
      student_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      lecturer_id TEXT NOT NULL REFERENCES accounts(id),
      course TEXT NOT NULL,
      course_id TEXT REFERENCES curriculum_courses(course_id),
      attendance_date TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('Present', 'Late', 'Absent', 'Excused')),
      remarks TEXT NOT NULL DEFAULT ''
    );

    CREATE TABLE IF NOT EXISTS lecturer_attendance (
      id ${idPk},
      lecturer_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      attendance_date TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('Present', 'Late', 'Absent', 'Excused')),
      remarks TEXT NOT NULL DEFAULT '',
      recorded_by TEXT NOT NULL REFERENCES accounts(id),
      UNIQUE (lecturer_id, attendance_date)
    );

    CREATE TABLE IF NOT EXISTS marks (
      id ${idPk},
      student_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      lecturer_id TEXT NOT NULL REFERENCES accounts(id),
      course TEXT NOT NULL,
      course_id TEXT REFERENCES curriculum_courses(course_id),
      assessment TEXT NOT NULL,
      score INTEGER NOT NULL CHECK (score BETWEEN 0 AND 100),
      grade TEXT NOT NULL,
      published INTEGER NOT NULL DEFAULT 1
    );

    CREATE TABLE IF NOT EXISTS registrations (
      id ${idPk},
      student_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      course TEXT NOT NULL,
      course_id TEXT REFERENCES curriculum_courses(course_id),
      semester INTEGER NOT NULL,
      status TEXT NOT NULL DEFAULT 'Registered',
      lecturer_id TEXT REFERENCES accounts(id),
      UNIQUE (student_id, course, semester)
    );

    CREATE TABLE IF NOT EXISTS feedback (
      id ${idPk},
      student_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      category TEXT NOT NULL,
      rating TEXT NOT NULL,
      message TEXT NOT NULL,
      created_at ${nowDefault}
    );

    CREATE TABLE IF NOT EXISTS support_tickets (
      id ${idPk},
      account_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      subject TEXT NOT NULL,
      message TEXT NOT NULL,
      status TEXT NOT NULL DEFAULT 'Open',
      created_at ${nowDefault}
    );

    CREATE TABLE IF NOT EXISTS leave_requests (
      id ${idPk},
      lecturer_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      start_date TEXT NOT NULL,
      end_date TEXT NOT NULL,
      reason TEXT NOT NULL,
      status TEXT NOT NULL DEFAULT 'Pending',
      created_at ${nowDefault}
    );

    CREATE TABLE IF NOT EXISTS elective_selections (
      student_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      degree_level TEXT NOT NULL,
      faculty_code TEXT NOT NULL,
      semester INTEGER NOT NULL,
      course_id TEXT NOT NULL REFERENCES curriculum_courses(course_id),
      UNIQUE (student_id, semester, course_id),
      CHECK (semester BETWEEN 1 AND 10)
    );

    CREATE TABLE IF NOT EXISTS timetable_entries (
      id ${idPk},
      degree_level TEXT NOT NULL,
      faculty_code TEXT NOT NULL,
      semester INTEGER NOT NULL,
      course_id TEXT REFERENCES curriculum_courses(course_id),
      entry_date TEXT,
      start_time TEXT,
      end_time TEXT,
      room TEXT,
      lecturer_id TEXT REFERENCES accounts(id)
    );

    CREATE TABLE IF NOT EXISTS file_submissions (
      id ${idPk},
      student_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      title TEXT NOT NULL,
      file_name TEXT NOT NULL,
      file_type TEXT NOT NULL,
      file_size INTEGER NOT NULL,
      storage_path TEXT,
      created_at ${nowDefault}
    );

    CREATE TABLE IF NOT EXISTS course_registrations (
      id ${idPk},
      name TEXT NOT NULL,
      first_name TEXT,
      last_name TEXT,
      highest_qualification TEXT NOT NULL,
      email TEXT NOT NULL,
      mobile_phone TEXT,
      sms_opt_in INTEGER NOT NULL DEFAULT 0,
      country TEXT,
      city TEXT,
      postal_code TEXT,
      current_school TEXT,
      graduation_year INTEGER,
      student_type TEXT,
      degree_level TEXT,
      academic_areas TEXT,
      intended_major TEXT,
      preferred_start_term TEXT,
      study_mode TEXT,
      referral_source TEXT,
      questions TEXT,
      privacy_consent INTEGER NOT NULL DEFAULT 0,
      department TEXT NOT NULL,
      marks_or_cgpa TEXT,
      status TEXT NOT NULL DEFAULT 'Pending',
      created_at ${nowDefault}
    );

    CREATE TABLE IF NOT EXISTS school_notices (
      id ${idPk},
      title TEXT NOT NULL,
      body TEXT NOT NULL,
      priority TEXT NOT NULL DEFAULT 'Normal',
      audience TEXT NOT NULL DEFAULT 'All',
      faculty_code TEXT,
      pinned INTEGER NOT NULL DEFAULT 0,
      author_id TEXT REFERENCES accounts(id) ON DELETE SET NULL,
      author_name TEXT NOT NULL DEFAULT 'Administration',
      created_at ${nowDefault}
    );

    CREATE TABLE IF NOT EXISTS school_calendar_events (
      id ${idPk},
      title TEXT NOT NULL,
      event_type TEXT NOT NULL DEFAULT 'Academic',
      start_date TEXT NOT NULL,
      end_date TEXT NOT NULL,
      description TEXT NOT NULL DEFAULT '',
      created_by TEXT REFERENCES accounts(id) ON DELETE SET NULL,
      created_at ${nowDefault}
    );

    CREATE TABLE IF NOT EXISTS school_exams (
      id ${idPk},
      course_id TEXT NOT NULL REFERENCES curriculum_courses(course_id),
      exam_date TEXT NOT NULL,
      start_time TEXT NOT NULL,
      end_time TEXT NOT NULL,
      room TEXT NOT NULL,
      exam_type TEXT NOT NULL DEFAULT 'Written',
      created_by TEXT REFERENCES accounts(id) ON DELETE SET NULL,
      created_at ${nowDefault}
    );

    CREATE TABLE IF NOT EXISTS fee_records (
      id ${idPk},
      student_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      semester INTEGER NOT NULL DEFAULT 1,
      title TEXT NOT NULL,
      amount_due INTEGER NOT NULL DEFAULT 0,
      amount_paid INTEGER NOT NULL DEFAULT 0,
      due_date TEXT,
      paid_date TEXT,
      receipt_number TEXT,
      status TEXT NOT NULL DEFAULT 'Pending',
      created_at ${nowDefault}
    );

    CREATE TABLE IF NOT EXISTS course_materials (
      id ${idPk},
      course_id TEXT NOT NULL REFERENCES curriculum_courses(course_id),
      week_number INTEGER NOT NULL DEFAULT 1,
      title TEXT NOT NULL,
      material_type TEXT NOT NULL DEFAULT 'Note',
      description TEXT NOT NULL DEFAULT '',
      resource_url TEXT NOT NULL DEFAULT '',
      created_by TEXT REFERENCES accounts(id) ON DELETE SET NULL,
      created_at ${nowDefault}
    );

    CREATE TABLE IF NOT EXISTS demo_seed_state (
      seed_key TEXT PRIMARY KEY,
      seeded_at ${nowDefault}
    );

    CREATE TABLE IF NOT EXISTS portal_settings (
      key TEXT PRIMARY KEY,
      value TEXT NOT NULL
    );
  `);

  // Safe additive upgrades for older SQLite volumes
  const regCols = [
    ['first_name', 'TEXT'], ['last_name', 'TEXT'], ['mobile_phone', 'TEXT'],
    ['sms_opt_in', 'INTEGER NOT NULL DEFAULT 0'], ['country', 'TEXT'], ['city', 'TEXT'],
    ['postal_code', 'TEXT'], ['current_school', 'TEXT'], ['graduation_year', 'INTEGER'],
    ['student_type', 'TEXT'], ['degree_level', 'TEXT'], ['academic_areas', 'TEXT'],
    ['intended_major', 'TEXT'], ['preferred_start_term', 'TEXT'], ['study_mode', 'TEXT'],
    ['referral_source', 'TEXT'], ['questions', 'TEXT'],
    ['privacy_consent', 'INTEGER NOT NULL DEFAULT 0'], ['marks_or_cgpa', 'TEXT'],
  ];
  for (const [col, def] of regCols) {
    await ensureColumn('course_registrations', col, def);
  }
  await ensureColumn('accounts', 'faculty_code', 'TEXT');
  await ensureColumn('accounts', 'email', 'TEXT');
  await ensureColumn('accounts', 'program', 'TEXT');
  await ensureColumn('accounts', 'student_number', 'TEXT');
  await ensureColumn('accounts', 'enrollment_status', 'TEXT');
  await ensureColumn('accounts', 'admission_year', 'INTEGER');
  await ensureColumn('accounts', 'staff_number', 'TEXT');
  await ensureColumn('accounts', 'title', 'TEXT');
  await ensureColumn('accounts', 'assigned_subjects', "TEXT NOT NULL DEFAULT '[]'");
  await ensureColumn('accounts', 'created_at', "TEXT NOT NULL DEFAULT ''");
  await ensureColumn('attendance', 'course_id', 'TEXT');
  await ensureColumn('marks', 'course_id', 'TEXT');
  await ensureColumn('registrations', 'course_id', 'TEXT');
  await ensureColumn('registrations', 'lecturer_id', 'TEXT');
  await ensureColumn('file_submissions', 'storage_path', 'TEXT');

  const defaultSettings = {
    elective_window_open: '1',
    university_name: 'Namma Kalike',
    academic_year: '2026–27',
    portal_announcement: '',
  };
  for (const [key, value] of Object.entries(defaultSettings)) {
    await run(
      'INSERT INTO portal_settings (key, value) VALUES (?, ?) ON CONFLICT (key) DO NOTHING',
      [key, value]
    );
  }

  // Backfill empty created_at rows harmlessly on legacy volumes
  await run("UPDATE accounts SET created_at = ? WHERE created_at = '' OR created_at IS NULL", [nowIso]).catch(() => {});
}

async function init() {
  if (isPostgres) {
    await openPostgres();
  } else {
    await openSqlite();
  }
  if (!schemaInitialized) {
    await initSchema();
    schemaInitialized = true;
  }
  return { dialect, databasePath: isPostgres ? '(external postgres)' : databasePath };
}

async function health() {
  await get('SELECT 1 AS ok');
  if (isPostgres) {
    return { status: 'ok', database: 'postgres' };
  }
  if (sqliteDriver === 'sql.js') {
    const sizeBytes = fs.existsSync(databasePath) ? fs.statSync(databasePath).size : 0;
    return { status: 'ok', database: 'sqlite', driver: 'sql.js', journalMode: 'MEMORY', sizeBytes };
  }
  const j = sqliteDb.pragma('journal_mode', { simple: true });
  const sizeBytes = fs.existsSync(databasePath) ? fs.statSync(databasePath).size : 0;
  return { status: 'ok', database: 'sqlite', driver: 'better-sqlite3', journalMode: String(j).toUpperCase(), sizeBytes };
}

async function close() {
  schemaInitialized = false;
  if (pgPool) {
    await pgPool.end();
    pgPool = null;
  }
  if (sqliteDb) {
    if (sqliteDriver === 'sql.js') {
      persistSqlJs();
    } else {
      try {
        sqliteDb.pragma('wal_checkpoint(TRUNCATE)');
      } catch {
        // ignore if not in WAL mode
      }
    }
    sqliteDb.close();
    sqliteDb = null;
    sqliteDriver = null;
  }
}

function formatTime(minutes) {
  const hours = Math.floor(minutes / 60);
  const mins = minutes % 60;
  return `${String(hours).padStart(2, '0')}:${String(mins).padStart(2, '0')}`;
}

async function timetableHasConflict(entry) {
  if (!entry.date || !entry.startTime || !entry.endTime) return false;
  const rows = await all(`
    SELECT id, room, lecturer_id AS "lecturerId", degree_level AS "degreeLevel",
      faculty_code AS "facultyCode", semester, start_time AS "startTime", end_time AS "endTime"
    FROM timetable_entries
    WHERE entry_date = ? AND start_time IS NOT NULL AND end_time IS NOT NULL
      AND start_time < ? AND end_time > ?
  `, [entry.date, entry.endTime, entry.startTime]);

  return rows.some((row) => {
    if (entry.excludeId && Number(row.id) === Number(entry.excludeId)) return false;
    const sameRoom = entry.room && row.room && entry.room.trim().toLowerCase() === row.room.trim().toLowerCase();
    const sameLecturer = entry.lecturerId && row.lecturerId && entry.lecturerId === row.lecturerId;
    const sameGroup = row.degreeLevel === entry.degreeLevel && row.facultyCode === entry.facultyCode && Number(row.semester) === Number(entry.semester);
    return sameRoom || sameLecturer || sameGroup;
  });
}

module.exports = {
  dialect,
  isPostgres,
  databasePath,
  uploadsDir,
  init,
  get,
  all,
  run,
  insert,
  exec,
  transaction,
  health,
  close,
  formatTime,
  timetableHasConflict,
};
