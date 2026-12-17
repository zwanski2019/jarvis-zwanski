/**
 * JARVIS ⇄ Telegram bridge.
 *
 * Telegram receives a deliberately restricted JARVIS session: only explicitly
 * allowlisted read-only MCP servers are exposed. Local files, Chrome, camera,
 * and UI-control tools remain available only to the local browser client.
 *
 * Env:
 *   TELEGRAM_BOT_TOKEN             (required) from @BotFather
 *   TELEGRAM_ALLOWED_CHAT_ID       (required for commands) only this private chat may command JARVIS
 *   JARVIS_TELEGRAM_BRIDGE_TOKEN   (required) shared local WebSocket bearer token
 *   JARVIS_TELEGRAM_MCP_ALLOWLIST  (optional) read-only MCP server names, comma-separated
 *   JARVIS_BRIDGE_PORT             (default 8787)
 *
 * A local outbox records an in-progress turn before execution and persists
 * response chunks before delivery. A failed Telegram send resumes delivery
 * without executing the JARVIS turn a second time.
 */
import WebSocket from 'ws'
import { chmod, mkdir, readFile, rename, writeFile } from 'node:fs/promises'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { splitTelegramMessage } from './lib/telegram-messages.mjs'

const TOKEN = process.env.TELEGRAM_BOT_TOKEN
const ALLOWED = String(process.env.TELEGRAM_ALLOWED_CHAT_ID ?? '').trim()
const BRIDGE_TOKEN = process.env.JARVIS_TELEGRAM_BRIDGE_TOKEN
const PORT = process.env.JARVIS_BRIDGE_PORT ?? '8787'
if (!TOKEN) {
  console.error('TELEGRAM_BOT_TOKEN not set')
  process.exit(1)
}
if (!BRIDGE_TOKEN || BRIDGE_TOKEN.length < 32) {
  console.error('JARVIS_TELEGRAM_BRIDGE_TOKEN must be set to a random value of at least 32 characters')
  process.exit(1)
}

const API = `https://api.telegram.org/bot${TOKEN}`
const FILE = `https://api.telegram.org/file/bot${TOKEN}`
const STATE_DIR = join(homedir(), '.jarvis')
const STATE_FILE = join(STATE_DIR, 'telegram-bridge-state.json')
let state = { offset: 0, pending: {}, bootstrapReported: false }

const tg = async (method, body) => {
  const r = await fetch(`${API}/${method}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(15000),
  })
  const payload = await r.json().catch(() => null)
  if (!r.ok || payload?.ok !== true) {
    const error = new Error(payload?.description || `Telegram ${method} failed (HTTP ${r.status})`)
    error.retryAfter = Number(payload?.parameters?.retry_after) || undefined
    throw error
  }
  return payload
}

async function loadState() {
  await mkdir(STATE_DIR, { recursive: true, mode: 0o700 })
  try {
    const parsed = JSON.parse(await readFile(STATE_FILE, 'utf8'))
    if (
      !Number.isSafeInteger(parsed.offset) ||
      parsed.offset < 0 ||
      !parsed.pending ||
      typeof parsed.pending !== 'object' ||
      Array.isArray(parsed.pending)
    ) {
      throw new Error('invalid Telegram bridge state shape')
    }
    state = {
      offset: parsed.offset,
      pending: parsed.pending,
      bootstrapReported: parsed.bootstrapReported === true,
    }
  } catch (error) {
    if (error?.code === 'ENOENT') return
    throw new Error(
      'Telegram bridge state is unreadable; refusing to reset the update offset and risk replaying a command.',
      { cause: error },
    )
  }
}

async function saveState() {
  const temporary = `${STATE_FILE}.${process.pid}.tmp`
  await writeFile(temporary, JSON.stringify(state), { mode: 0o600 })
  await chmod(temporary, 0o600)
  await rename(temporary, STATE_FILE)
}

const typing = async (chat) => {
  try {
    await tg('sendChatAction', { chat_id: chat, action: 'typing' })
  } catch {
    // Typing indicators are best-effort and must not block the command.
  }
}

/** One JARVIS turn over a fresh, token-authenticated, restricted WebSocket. */
function askJarvis(prompt) {
  return new Promise((resolve) => {
    const ws = new WebSocket(`ws://localhost:${PORT}/?client=telegram`, {
      headers: { authorization: `Bearer ${BRIDGE_TOKEN}` },
    })
    let asked = false
    let settled = false
    let text = ''

    const finish = (status, message = '') => {
      if (settled) return
      settled = true
      clearTimeout(hard)
      try {
        ws.close()
      } catch {}
      resolve({ status, text: text.trim(), message })
    }

    // No short idle timer: MCP tools may legitimately take longer than 25s.
    // A hard limit remains, and its outcome is explicitly marked unknown.
    const hard = setTimeout(
      () => finish('unknown', 'The JARVIS turn exceeded the five-minute limit.'),
      5 * 60 * 1000,
    )

    ws.on('message', (raw) => {
      let message
      try {
        message = JSON.parse(raw.toString())
      } catch {
        return
      }

      if (message.type === 'ready' && !asked) {
        // Ask even when the allowlisted MCP server list is empty; the model
        // can still answer without external tools.
        asked = true
        try {
          ws.send(JSON.stringify({ type: 'ask', id: 'tg', text: prompt }))
        } catch {
          finish('unknown', 'The request could not be sent to the JARVIS bridge.')
        }
        return
      }

      if (message.type === 'text' && typeof message.delta === 'string') {
        text += message.delta
      }
      if (message.type === 'done') {
        if (typeof message.text === 'string') text = message.text
        finish('success')
      } else if (message.type === 'error') {
        finish('error', typeof message.message === 'string' ? message.message : 'JARVIS reported an error.')
      }
    })

    ws.on('error', () => finish('unknown', 'The JARVIS bridge connection was interrupted.'))
    ws.on('close', () => {
      if (!settled) finish('unknown', 'The JARVIS connection closed before a final result.')
    })
  })
}

/** Transcribe a Telegram voice note through the bridge's ElevenLabs Scribe. */
async function transcribe(fileId) {
  const filePath = await tg('getFile', { file_id: fileId })
    .then((response) => response?.result?.file_path)
    .catch(() => null)
  if (!filePath) return null

  const audioResponse = await fetch(`${FILE}/${filePath}`, {
    signal: AbortSignal.timeout(30000),
  })
  if (!audioResponse.ok) return null
  const audio = Buffer.from(await audioResponse.arrayBuffer())
  if (audio.length === 0 || audio.length > 20 * 1024 * 1024) return null

  const response = await fetch(`http://localhost:${PORT}/stt`, {
    method: 'POST',
    headers: { 'content-type': 'audio/ogg' },
    body: audio,
    signal: AbortSignal.timeout(30000),
  })
  if (!response.ok) return null
  const body = await response.text()
  try {
    return JSON.parse(body).text ?? body
  } catch {
    return body
  }
}

function isAuthorized(msg) {
  const chat = String(msg.chat?.id ?? '')
  return Boolean(ALLOWED) &&
    msg.chat?.type === 'private' &&
    String(msg.from?.id ?? '') === ALLOWED &&
    chat === ALLOWED
}

async function responseForMessage(msg) {
  const chat = String(msg.chat?.id ?? '')
  let prompt = msg.text

  if (!prompt && msg.voice) {
    await typing(chat)
    prompt = await transcribe(msg.voice.file_id)
    if (!prompt) return 'I could not transcribe that voice note. Please try again or send text.'
  }
  if (!prompt) return 'Send text or a voice note.'
  if (prompt.trim() === '/start') return 'JARVIS online. Text or voice-note me anything.'

  await typing(chat)
  const result = await askJarvis(prompt)
  const partial = result.text
    ? `\n\nPartial output (not confirmed complete):\n${result.text}`
    : ''

  if (result.status === 'success') {
    return result.text || 'JARVIS completed the turn without a text response.'
  }
  if (result.status === 'error') {
    return `⚠️ JARVIS reported a turn failure: ${result.message} The turn may have completed actions before failing; check local JARVIS state before retrying.${partial}`
  }
  return `⚠️ JARVIS outcome is unknown: ${result.message} The turn may have performed an action; check local JARVIS state before retrying.${partial}`
}

function makeEntry(chatId, text, status = 'ready') {
  const chunks = splitTelegramMessage(text).filter((chunk) => chunk.trim().length > 0)
  return {
    chatId,
    status,
    chunks: chunks.length ? chunks : ['(no response)'],
    nextChunk: 0,
    createdAt: new Date().toISOString(),
  }
}

async function advanceOffset(updateId) {
  state.offset = Math.max(state.offset, Number(updateId) + 1)
  await saveState()
}

/**
 * Process one update. The started marker is durable before JARVIS is invoked;
 * after a crash, a started entry becomes UNKNOWN rather than re-running a
 * potentially effectful turn. Ready entries resume at their last saved chunk.
 */
async function processUpdate(update) {
  const updateId = String(update.update_id)
  const msg = update.message
  if (!msg) {
    await advanceOffset(update.update_id)
    return
  }

  let entry = state.pending[updateId]
  if (!entry) {
    const chatId = String(msg.chat?.id ?? '')
    if (!ALLOWED) {
      const bootstrapAllowed =
        msg.chat?.type === 'private' &&
        String(msg.from?.id ?? '') === chatId &&
        !state.bootstrapReported
      if (!bootstrapAllowed) {
        await advanceOffset(update.update_id)
        return
      }
      state.bootstrapReported = true
      entry = makeEntry(
        chatId,
        `Your chat id is ${chatId}. Set TELEGRAM_ALLOWED_CHAT_ID to it and restart.`,
      )
      state.pending[updateId] = entry
      await saveState()
    } else if (!isAuthorized(msg)) {
      // Ignore unauthorized traffic silently; it must not queue denial replies
      // ahead of the configured operator's commands.
      await advanceOffset(update.update_id)
      return
    } else {
      entry = makeEntry(chatId, '', 'started')
      state.pending[updateId] = entry
      await saveState()

      let answer
      try {
        answer = await responseForMessage(msg)
      } catch (error) {
        answer = `⚠️ Telegram/JARVIS bridge error: ${error instanceof Error ? error.name : 'unknown error'}. Check the local bridge before retrying.`
      }
      entry.status = 'ready'
      entry.chunks = splitTelegramMessage(answer).filter((chunk) => chunk.trim().length > 0)
      if (!entry.chunks.length) entry.chunks = ['(no response)']
      entry.nextChunk = 0
      await saveState()
    }
  } else if (entry.status === 'started') {
    entry.status = 'ready'
    entry.chunks = splitTelegramMessage(
      '⚠️ The previous process stopped while this JARVIS turn was running. Its outcome is unknown; it was not re-executed. Check local JARVIS state before retrying.',
    )
    entry.nextChunk = 0
    await saveState()
  }

  if (entry.status !== 'ready' || !Array.isArray(entry.chunks)) {
    throw new Error(`Invalid pending Telegram outbox entry for update ${updateId}`)
  }

  while (entry.nextChunk < entry.chunks.length) {
    const chunk = entry.chunks[entry.nextChunk]
    await tg('sendMessage', { chat_id: entry.chatId, text: chunk })
    entry.nextChunk += 1
    await saveState()
  }

  delete state.pending[updateId]
  state.offset = Math.max(state.offset, Number(update.update_id) + 1)
  await saveState()
}

async function main() {
  await loadState()
  console.log(
    '[jarvis-tg] bridge up' +
      (ALLOWED ? '' : ' (no allowed chat id yet — one private message will return its chat id)'),
  )

  let consecutiveFailures = 0
  for (;;) {
    try {
      const response = await fetch(`${API}/getUpdates?timeout=30&offset=${state.offset}`, {
        signal: AbortSignal.timeout(35000),
      })
      const payload = await response.json().catch(() => null)
      if (!response.ok || payload?.ok !== true || !Array.isArray(payload.result)) {
        const error = new Error(payload?.description || `Telegram polling failed (HTTP ${response.status})`)
        error.retryAfter = Number(payload?.parameters?.retry_after) || undefined
        throw error
      }

      consecutiveFailures = 0
      for (const update of payload.result) {
        // Offset advances only after a message is delivered or deliberately
        // ignored. Failed sends leave the same update pending for outbox retry.
        await processUpdate(update)
      }
    } catch (error) {
      consecutiveFailures = Math.min(consecutiveFailures + 1, 6)
      const retryAfter = Number(error?.retryAfter)
      const delay = Number.isFinite(retryAfter) && retryAfter > 0
        ? Math.min(retryAfter, 60) * 1000
        : Math.min(60000, 5000 * (2 ** (consecutiveFailures - 1)))
      console.error('[jarvis-tg] poll/delivery error', error?.message, `— retrying in ${Math.ceil(delay / 1000)}s`)
      await new Promise((resolve) => setTimeout(resolve, delay))
    }
  }
}

main().catch((error) => {
  console.error('[jarvis-tg] startup failed:', error?.message)
  process.exit(1)
})
