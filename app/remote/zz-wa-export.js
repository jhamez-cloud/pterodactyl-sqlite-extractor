'use strict'

// Lightweight incremental exporter for the Pterodactyl WhatsApp bot.
// The FastAPI backend drops a request JSON into /levanter/temp, this worker
// exports messages.id > cursor plus rows already marked deleted to a tiny
// SQLite file, then publishes it atomically for SFTP download.

const fs = require('fs')
const path = require('path')
const sqlite3 = require('sqlite3')

const PLUGIN_VERSION = 6
const ROOT = path.resolve(__dirname, '..')
const TEMP_DIR = path.join(ROOT, 'temp')
const REQUEST_FILE = path.join(TEMP_DIR, 'wa_export_request.json')
const LOCK_FILE = path.join(TEMP_DIR, 'wa_export.lock')
const STATUS_FILE = path.join(TEMP_DIR, 'wa_export_worker.json')
const ERROR_FILE = path.join(TEMP_DIR, 'wa_export_error.json')

const POLL_MS = 1500
const HEARTBEAT_MS = 10000
const LOCK_STALE_MS = 10 * 60 * 1000
const OLD_EXPORT_MS = 60 * 60 * 1000

let currentState = 'ready'
let activeRequest = null
let busy = false
let currentSourcePath = chooseSourceFile()
let baileysProtoPromise = null

function chooseSourceFile() {
  const candidates = ['msgstore.db', 'messages.db']
    .map((name) => path.join(ROOT, name))
    .filter((file) => fs.existsSync(file))
    .map((file) => {
      try {
        return { file, mtime: fs.statSync(file).mtimeMs }
      } catch (_) {
        return null
      }
    })
    .filter(Boolean)

  candidates.sort((left, right) => {
    if (left.mtime !== right.mtime) return right.mtime - left.mtime
    return left.file.endsWith('msgstore.db') ? -1 : 1
  })

  return candidates[0]?.file || path.join(ROOT, 'messages.db')
}

function getBaileysProto() {
  if (!baileysProtoPromise) {
    baileysProtoPromise = import('baileys')
      .then((module) => module.proto)
      .catch((error) => {
        baileysProtoPromise = null
        throw error
      })
  }
  return baileysProtoPromise
}

function normalizeJid(value) {
  if (typeof value !== 'string') return ''
  const raw = value.trim()
  if (!raw || !raw.includes('@')) return ''
  const [local, server] = raw.split('@')
  return `${local.split(':')[0]}@${server.toLowerCase()}`
}

function isLidJid(jid) {
  return jid.endsWith('@lid')
}

function isPhoneJid(jid) {
  return jid.endsWith('@s.whatsapp.net') || jid.endsWith('@c.us')
}

function addAliasPair(aliases, left, right) {
  const first = normalizeJid(left)
  const second = normalizeJid(right)
  let lid = ''
  let phone = ''
  if (isLidJid(first) && isPhoneJid(second)) {
    lid = first
    phone = second
  } else if (isLidJid(second) && isPhoneJid(first)) {
    lid = second
    phone = first
  }
  if (lid && phone && !aliases.has(lid)) {
    aliases.set(lid, phone)
  }
}

async function buildContactAliases(database) {
  const rows = await all(
    database,
    'SELECT key FROM src.messages ' +
      "WHERE key IS NOT NULL AND key LIKE '%@lid%' " +
      "AND (key LIKE '%@s.whatsapp.net%' OR key LIKE '%@c.us%') " +
      'ORDER BY id'
  )
  const aliases = new Map()
  for (const row of rows) {
    let key
    try {
      key = JSON.parse(row.key || '{}')
    } catch (_) {
      continue
    }
    if (!key || typeof key !== 'object') continue
    addAliasPair(aliases, key.remoteJid, key.remoteJidAlt)
    addAliasPair(aliases, key.participant, key.participantAlt)
  }
  return aliases
}

async function writeContactAliases(database, aliases) {
  await run(
    database,
    'CREATE TABLE contact_aliases (lid_jid TEXT PRIMARY KEY, phone_jid TEXT NOT NULL)'
  )
  if (!aliases.size) return
  await run(database, 'BEGIN')
  for (const [lid, phone] of aliases) {
    await run(database, 'INSERT INTO contact_aliases (lid_jid, phone_jid) VALUES (?, ?)', [
      lid,
      phone,
    ])
  }
  await run(database, 'COMMIT')
}

if (!globalThis.__levanterWaExporter) {
  globalThis.__levanterWaExporter = { startedAt: Date.now() }
  startExporter()
}

function startExporter() {
  fs.mkdirSync(TEMP_DIR, { recursive: true })
  cleanupOldExports()
  writeStatus('ready')

  const pollTimer = setInterval(() => {
    void poll()
  }, POLL_MS)
  const heartbeatTimer = setInterval(() => {
    writeStatus(currentState)
  }, HEARTBEAT_MS)

  pollTimer.unref?.()
  heartbeatTimer.unref?.()
  void poll()
}

function writeStatus(state = currentState, extra = {}) {
  currentState = state
  try {
    currentSourcePath = chooseSourceFile()
    writeJson(STATUS_FILE, {
      plugin_version: PLUGIN_VERSION,
      state,
      pid: process.pid,
      active_request: activeRequest,
      source_key: path.basename(currentSourcePath),
      source_path: currentSourcePath,
      heartbeat_at: new Date().toISOString(),
      ...extra,
    })
  } catch (_) {
    // Never let a status write take down the bot process.
  }
}

function writeJson(file, value) {
  const temporary = `${file}.${process.pid}.tmp`
  fs.writeFileSync(temporary, JSON.stringify(value, null, 2))
  fs.renameSync(temporary, file)
}

function readJson(file) {
  try {
    return JSON.parse(fs.readFileSync(file, 'utf8'))
  } catch (error) {
    if (error.code === 'ENOENT') return null
    throw error
  }
}

function safeUnlink(file) {
  try {
    fs.unlinkSync(file)
  } catch (error) {
    if (error.code !== 'ENOENT') throw error
  }
}

function cleanupOldExports() {
  const cutoff = Date.now() - OLD_EXPORT_MS
  for (const name of fs.readdirSync(TEMP_DIR)) {
    if (!/^wa_export_[A-Za-z0-9_-]+\.db$/.test(name)) continue
    const file = path.join(TEMP_DIR, name)
    try {
      if (fs.statSync(file).mtimeMs < cutoff) fs.unlinkSync(file)
    } catch (_) {
      // A concurrent cleanup or request may have removed it already.
    }
  }
}

function acquireLock(requestId) {
  const payload = JSON.stringify({
    request_id: requestId,
    pid: process.pid,
    started_at: new Date().toISOString(),
  })

  try {
    const descriptor = fs.openSync(LOCK_FILE, 'wx')
    fs.writeFileSync(descriptor, payload)
    fs.closeSync(descriptor)
    return true
  } catch (error) {
    if (error.code !== 'EEXIST') throw error

    try {
      const stat = fs.statSync(LOCK_FILE)
      if (Date.now() - stat.mtimeMs > LOCK_STALE_MS) {
        safeUnlink(LOCK_FILE)
        return acquireLock(requestId)
      }
    } catch (statError) {
      if (statError.code === 'ENOENT') return acquireLock(requestId)
      throw statError
    }

    return false
  }
}

function normalizeRequest(request) {
  if (!request || typeof request !== 'object') {
    throw new Error('Invalid export request')
  }

  const requestId = String(request.request_id || '').trim()
  if (!/^[A-Za-z0-9_-]{8,80}$/.test(requestId)) {
    throw new Error('Invalid request_id')
  }

  const cursor = Number(request.cursor)
  if (!Number.isSafeInteger(cursor) || cursor < 0) {
    throw new Error('Invalid cursor')
  }

  const output = path.basename(String(request.output || ''))
  if (!/^wa_export_[A-Za-z0-9_-]+\.db$/.test(output)) {
    throw new Error('Invalid output filename')
  }

  let session = null
  if (request.session !== undefined && request.session !== null) {
    const rawSession = String(request.session).trim()
    if (rawSession) {
      if (!/^[A-Za-z0-9_-]{1,64}$/.test(rawSession)) {
        throw new Error('Invalid session filter')
      }
      session = rawSession
    }
  }

  return {
    requestId,
    cursor,
    output,
    outputPath: path.join(TEMP_DIR, output),
    session,
  }
}

async function poll() {
  if (busy) return

  let request
  try {
    request = readJson(REQUEST_FILE)
  } catch (error) {
    writeJson(ERROR_FILE, {
      error: `Invalid export request: ${error.message}`,
      updated_at: new Date().toISOString(),
    })
    safeUnlink(REQUEST_FILE)
    return
  }

  if (!request) return

  busy = true
  const requestId = String(request.request_id || 'unknown')
  let locked = false
  let claimed = false

  try {
    locked = acquireLock(requestId)
    if (!locked) return
    claimed = true

    await processRequest(request)
  } catch (error) {
    const message = error && error.message ? error.message : String(error)
    try {
      writeJson(ERROR_FILE, {
        request_id: requestId,
        error: message,
        updated_at: new Date().toISOString(),
      })
    } catch (_) {
      // Error reporting must not mask the original failure.
    }
    writeStatus('error', { last_error: message })
  } finally {
    if (locked) safeUnlink(LOCK_FILE)
    if (claimed) safeUnlink(REQUEST_FILE)
    activeRequest = null
    busy = false
  }
}

async function processRequest(request) {
  const { requestId, cursor, outputPath, session } = normalizeRequest(request)
  const temporaryPath = `${outputPath}.tmp`
  const sourcePath = chooseSourceFile()

  currentSourcePath = sourcePath
  activeRequest = requestId
  writeStatus('processing', {
    cursor,
    session_filter: session || 'all',
    source_key: path.basename(sourcePath),
  })
  safeUnlink(ERROR_FILE)
  safeUnlink(temporaryPath)
  safeUnlink(outputPath)

  let target = null

  try {
    target = await openDatabase(temporaryPath, sqlite3.OPEN_READWRITE | sqlite3.OPEN_CREATE)
    await run(target, 'PRAGMA journal_mode = DELETE')
    await run(target, 'PRAGMA synchronous = FULL')

    const source = sourcePath.replace(/'/g, "''")
    await run(target, `ATTACH DATABASE '${source}' AS src`)

    const columns = await all(target, 'PRAGMA src.table_info(messages)')
    const columnNames = new Set(columns.map((column) => column.name))
    const msgstoreSchema = columnNames.has('raw') && columnNames.has('chat')
    if (session !== null && (!msgstoreSchema || !columnNames.has('session'))) {
      throw new Error('Session filtering requires the msgstore.db schema with a session column')
    }
    const sourceMaxRow =
      session !== null
        ? await get(target, 'SELECT MAX(id) AS max_id FROM src.messages WHERE session = ?', [
            session,
          ])
        : await get(target, 'SELECT MAX(id) AS max_id FROM src.messages')
    const sourceMaxId = Number(sourceMaxRow?.max_id || 0)
    const effectiveCursor = cursor > sourceMaxId ? 0 : cursor
    let rowCount = 0
    let maxId = effectiveCursor
    let aliasCount = 0

    if (msgstoreSchema) {
      const proto = await getBaileysProto()
      const rows =
        session !== null
          ? await all(
              target,
              'SELECT id, mid, chat, fromMe, ts, key, raw, edits, deleted ' +
                'FROM src.messages WHERE session = ? ' +
                'AND (id > ? OR COALESCE(deleted, 0) != 0) ORDER BY id',
              [session, effectiveCursor]
            )
          : await all(
              target,
              'SELECT id, mid, chat, fromMe, ts, key, raw, edits, deleted ' +
                'FROM src.messages ' +
                'WHERE id > ? OR COALESCE(deleted, 0) != 0 ORDER BY id',
              [effectiveCursor]
            )
      rowCount = rows.length
      maxId = rows.length
        ? Math.max(effectiveCursor, Number(rows[rows.length - 1].id))
        : effectiveCursor

      await run(
        target,
        'CREATE TABLE messages (id INTEGER PRIMARY KEY, mid TEXT, m TEXT, ' +
          '"delete" INTEGER DEFAULT 0, createdAt TEXT, updatedAt TEXT)'
      )
      await run(target, 'BEGIN')
      for (const row of rows) {
        const payload = decodeMsgstoreRow(proto, row)
        if (!payload) continue
        await run(
          target,
          'INSERT INTO messages (id, mid, m, "delete", createdAt, updatedAt) ' +
            'VALUES (?, ?, ?, ?, ?, ?)',
          [
            row.id,
            payload.mid,
            payload.json,
            row.deleted ? 1 : 0,
            payload.createdAt,
            payload.createdAt,
          ]
        )
      }
      await run(target, 'COMMIT')

      const aliases = await buildContactAliases(target)
      await writeContactAliases(target, aliases)
      aliasCount = aliases.size
    } else if (columnNames.has('m')) {
      const deletedClause = columnNames.has('delete') ? ' OR COALESCE("delete", 0) != 0' : ''
      const countRow = await get(
        target,
        `SELECT COUNT(*) AS count FROM src.messages WHERE id > ?${deletedClause}`,
        [effectiveCursor]
      )
      const maxRow = await get(
        target,
        'SELECT MAX(id) AS max_id FROM src.messages WHERE id > ?',
        [effectiveCursor]
      )

      rowCount = Number(countRow?.count || 0)
      maxId = Math.max(effectiveCursor, Number(maxRow?.max_id || 0))
      await run(
        target,
        `CREATE TABLE messages AS SELECT * FROM src.messages ` +
          `WHERE id > ${effectiveCursor}${deletedClause} ORDER BY id`
      )
      await run(
        target,
        'CREATE TABLE contact_aliases (lid_jid TEXT PRIMARY KEY, phone_jid TEXT NOT NULL)'
      )
    } else {
      throw new Error('Unsupported messages table schema')
    }

    await run(
      target,
      'CREATE TABLE export_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)'
    )

    const metadata = {
      export_version: 1,
      request_id: requestId,
      cursor: effectiveCursor,
      requested_cursor: cursor,
      cursor_reset: effectiveCursor !== cursor,
      source_max_id: sourceMaxId,
      max_id: maxId,
      row_count: rowCount,
      source_path: sourcePath,
      source_key: path.basename(sourcePath),
      source_schema: msgstoreSchema ? 'msgstore' : 'messages',
      session_filter: session || '',
      alias_count: aliasCount,
      created_at: new Date().toISOString(),
    }

    for (const [key, value] of Object.entries(metadata)) {
      await run(
        target,
        'INSERT INTO export_meta (key, value) VALUES (?, ?)',
        [key, String(value)]
      )
    }

    await run(target, 'DETACH DATABASE src')
    await closeDatabase(target)
    target = null

    fs.renameSync(temporaryPath, outputPath)
    writeStatus('ready', {
      last_request_id: requestId,
      last_rows: rowCount,
      last_max_id: maxId,
      last_source_key: path.basename(sourcePath),
      last_session_filter: session || 'all',
      last_alias_count: aliasCount,
      last_output: path.basename(outputPath),
    })
  } catch (error) {
    safeUnlink(temporaryPath)
    throw error
  } finally {
    if (target !== null) {
      try {
        await closeDatabase(target)
      } catch (_) {
        // The original error is more useful than a close failure.
      }
    }
  }
}

function decodeMsgstoreRow(proto, row) {
  let info
  try {
    info = proto.WebMessageInfo.decode(row.raw)
  } catch (_) {
    return null
  }

  const key = { ...(info.key || {}) }
  try {
    Object.assign(key, JSON.parse(row.key || '{}'))
  } catch (_) {
    // The raw key is still usable if the JSON key column is malformed.
  }

  if (!key.remoteJid) key.remoteJid = row.chat
  if (key.fromMe === undefined) key.fromMe = Boolean(row.fromMe)
  if (!key.id) key.id = row.mid

  const timestamp = Number(row.ts || info.messageTimestamp || 0)
  const createdAt =
    timestamp > 0 ? new Date(timestamp * 1000).toISOString() : new Date().toISOString()

  return {
    mid: String(row.mid || key.id || ''),
    json: JSON.stringify({
      content: {
        key,
        message: info.message || {},
        pushName: info.pushName || '',
      },
    }),
    createdAt,
  }
}

function openDatabase(file, mode) {
  return new Promise((resolve, reject) => {
    const database = new sqlite3.Database(file, mode, (error) => {
      if (error) reject(error)
      else resolve(database)
    })
  })
}

function closeDatabase(database) {
  return new Promise((resolve, reject) => {
    database.close((error) => {
      if (error) reject(error)
      else resolve()
    })
  })
}

function run(database, sql, params = []) {
  return new Promise((resolve, reject) => {
    database.run(sql, params, function onRun(error) {
      if (error) reject(error)
      else resolve(this)
    })
  })
}

function get(database, sql, params = []) {
  return new Promise((resolve, reject) => {
    database.get(sql, params, (error, row) => {
      if (error) reject(error)
      else resolve(row)
    })
  })
}

function all(database, sql, params = []) {
  return new Promise((resolve, reject) => {
    database.all(sql, params, (error, rows) => {
      if (error) reject(error)
      else resolve(rows || [])
    })
  })
}
