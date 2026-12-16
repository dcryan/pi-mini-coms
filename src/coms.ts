// coms: peer-to-peer messaging between pi sessions on the same machine.
//
// Every message gets an id. The receiver answers by calling coms_reply with
// that id, so a reply can only ever go to the message it answers. Replies the
// sender is not blocking on are delivered back into its conversation.
//
// Agents are in one or more groups and can message anyone they share a group
// with. A broadcast goes to every other member of one group; nobody owes an
// answer.

import * as crypto from "node:crypto";
import * as fs from "node:fs";
import type * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { createRegistry, type RegistryEntry, sharesGroup } from "./registry.ts";
import { type PoolRow, renderPool, toolRenderers, type TuiDeps } from "./render.ts";
import { bindEndpoint, isDeadEndpointError, LINE_CAP_BYTES, makeEndpoint, nowIso, readOneLine, sendEnvelope, ulid } from "./transport.ts";

export interface ComsOptions {
	comsDir?: string;
	timeoutMs?: number;
	pingIntervalMs?: number;
	pingTimeoutMs?: number;
	/** A heartbeat older than this, plus a failed ping, means the agent is hung. */
	staleMs?: number;
	tui?: TuiDeps;
}

interface Envelope {
	type: "prompt" | "response" | "ping" | "broadcast";
	msg_id: string;
	sender_session: string;
	sender_endpoint: string;
	timestamp: string;
}

interface PromptEnvelope extends Envelope {
	type: "prompt";
	prompt: string;
	sender_name: string;
	sender_cwd: string;
	response_schema?: object | null;
}

interface ResponseEnvelope extends Envelope {
	type: "response";
	sender_name?: string;
	response: unknown;
	error?: string | null;
}

interface BroadcastEnvelope extends Envelope {
	type: "broadcast";
	group: string;
	sender_name: string;
	sender_cwd: string;
	message: string;
}

interface AgentCard {
	name: string;
	purpose: string;
	model: string;
	color: string;
	context_used_pct: number;
	queue_depth: number;
}

interface JoinOptions {
	name?: string;
	/** Groups to be in; defaults to the current ones, else "default". */
	groups?: string[];
	purpose?: string;
}

interface Result {
	response?: unknown;
	error?: string | null;
}

/** A message this agent sent and is waiting on. */
interface Outbound {
	msg_id: string;
	target_name: string;
	target_session: string;
	created_at: string;
	promise: Promise<Result>;
	resolve: (r: Result) => void;
	timer: ReturnType<typeof setTimeout> | null;
	result?: Result;
	/** coms_await calls currently blocking on this message. */
	awaiting: number;
}

/** A message this agent received and has not answered yet. */
interface Inbound {
	msg_id: string;
	sender_name: string;
	sender_session: string;
	sender_endpoint: string;
	response_schema: object | null;
	/** The message has reached the model's context. */
	delivered: boolean;
	/** The agent was already told once to answer it. */
	reminded: boolean;
}

const FALLBACK_PALETTE = ["#72F1B8", "#36F9F6", "#FF7EDB", "#FEDE5D", "#C792EA", "#FF8B39", "#4D9DE0", "#FFAA8B"];
const KEEPALIVE_INTERVAL_MS = 30_000;

function isValidHex(hex: string | undefined): hex is string {
	return !!hex && /^#[0-9a-fA-F]{6}$/.test(hex);
}

function fallbackColor(sessionId: string): string {
	const h = crypto.createHash("sha256").update(sessionId).digest();
	return FALLBACK_PALETTE[h[0] % FALLBACK_PALETTE.length];
}

function stringify(value: unknown): string {
	return typeof value === "string" ? value : JSON.stringify(value, null, 2);
}

function text(t: string) {
	return [{ type: "text" as const, text: t }];
}

/** name/description/color from the frontmatter of a --system-prompt or --append-system-prompt .md file. */
function frontmatterFromArgv(argv: string[]): { name?: string; description?: string; color?: string } {
	for (const flag of ["--system-prompt", "--append-system-prompt"]) {
		const i = argv.indexOf(flag);
		const file = i >= 0 ? argv[i + 1] : undefined;
		if (!file?.endsWith(".md")) continue;
		try {
			const match = fs.readFileSync(file, "utf-8").match(/^---\n([\s\S]*?)\n---\n/);
			if (!match) return {};
			const fm: Record<string, string> = {};
			for (const line of match[1].split("\n")) {
				const idx = line.indexOf(":");
				if (idx <= 0) continue;
				fm[line.slice(0, idx).trim()] = line.slice(idx + 1).trim().replace(/^(["'])(.*)\1$/, "$2");
			}
			return { name: fm.name, description: fm.description, color: fm.color };
		} catch {
			return {};
		}
	}
	return {};
}

export function installComs(pi: any, options: ComsOptions = {}) {
	const comsDir = options.comsDir ?? process.env.PI_COMS_DIR ?? path.join(os.homedir(), ".pi", "coms");
	const timeoutMs = options.timeoutMs ?? (Number(process.env.PI_COMS_TIMEOUT_MS) || 1_800_000);
	const pingIntervalMs = options.pingIntervalMs ?? (Number(process.env.PI_COMS_PING_INTERVAL_MS) || 10_000);
	const pingTimeoutMs = options.pingTimeoutMs ?? 2_000;
	const staleMs = options.staleMs ?? 3 * KEEPALIVE_INTERVAL_MS;
	const tui = options.tui;
	const registry = createRegistry(comsDir);
	const renderers = tui ? toolRenderers(tui) : null;

	pi.registerFlag("coms", { description: "Join coms at startup (also implied by --coms-name)", type: "boolean", default: false });
	pi.registerFlag("coms-name", { description: "coms agent name; joins coms (default: system prompt frontmatter, then agent-XXXXXX)", type: "string" });
	pi.registerFlag("coms-purpose", { description: "coms agent purpose shown to peers", type: "string" });
	pi.registerFlag("coms-group", { description: "coms groups, comma-separated; agents see and message only agents they share a group with (default: default)", type: "string" });
	pi.registerFlag("coms-project", { description: "Old name for --coms-group", type: "string" });
	pi.registerFlag("coms-color", { description: "coms agent color as #RRGGBB", type: "string" });
	pi.registerFlag("coms-explicit", { description: "Hide this agent from discovery; peers must address it by exact name", type: "boolean", default: false });

	let identity: {
		session_id: string;
		name: string;
		purpose: string;
		color: string;
		/** Groups this agent is in, in the order it joined them; never empty. */
		groups: string[];
		explicit: boolean;
		cwd: string;
		endpoint: string;
		started_at: string;
	} | null = null;
	let currentCtx: any = null;
	// Once the session has shut down, pi and ctx throw on any use, and a throw
	// from a timer or socket callback would take the whole pi process down.
	// Everything that can run after shutdown checks this first.
	let disposed = false;
	const eventUnsubscribers: (() => void)[] = [];
	let server: net.Server | null = null;
	let pingTimer: ReturnType<typeof setInterval> | null = null;
	let keepaliveTimer: ReturnType<typeof setInterval> | null = null;
	const peerCards = new Map<string, AgentCard & { staleCount: number }>();
	const outbound = new Map<string, Outbound>();
	const inbound = new Map<string, Inbound>();

	/** Runs a pi or ctx call unless the session has shut down; false if it didn't happen. */
	function guarded(fn: () => void): boolean {
		if (disposed) return false;
		try {
			fn();
			return true;
		} catch {
			return false;
		}
	}

	function log(event: string, data: Record<string, unknown> = {}): void {
		guarded(() => pi.appendEntry("coms-log", { event, ...data }));
	}

	function modelId(): string {
		let id = "unknown";
		guarded(() => { id = currentCtx?.model?.id ?? id; });
		return id;
	}

	function contextUsedPct(): number {
		let pct = 0;
		guarded(() => { pct = Math.round(currentCtx?.getContextUsage?.()?.percent ?? 0); });
		return pct;
	}

	function updateStatus(): void {
		const self = identity;
		if (!self) return;
		const unanswered = inbound.size > 0 ? ` · ${inbound.size} unanswered` : "";
		guarded(() => {
			if (currentCtx?.hasUI) currentCtx.ui.setStatus("coms", `📡 ${self.name} · ${self.groups.join(", ")}${unanswered}`);
		});
	}

	/** Live agents that share a group with this one, itself left out. */
	function peers(): RegistryEntry[] {
		const self = identity;
		if (!self) return [];
		return registry.live().filter((e) => e.session_id !== self.session_id && sharesGroup(e, self));
	}

	// ━━ Delivery into this conversation ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

	function deliverInbound(msg: Inbound, prompt: string, senderCwd: string): void {
		if (disposed) throw new Error("session has shut down");
		const schema = msg.response_schema
			? `\n\nYour response must be JSON matching this schema:\n${JSON.stringify(msg.response_schema, null, 2)}`
			: "";
		pi.sendMessage(
			{
				customType: "coms-inbound",
				content: `📨 coms message from ${msg.sender_name} (msg_id ${msg.msg_id}, cwd ${senderCwd})\n\n${prompt}${schema}\n\n`
					+ `Answer with coms_reply(msg_id: "${msg.msg_id}"). Only coms_reply reaches ${msg.sender_name}.`,
				display: true,
				details: { msg_id: msg.msg_id, sender: msg.sender_name },
			},
			{ deliverAs: "followUp", triggerTurn: true },
		);
	}

	// Reached from socket handlers and timers, so it must never throw.
	function deliverReply(out: Outbound): void {
		const r = out.result!;
		const body = r.error ? `✗ ${r.error}` : stringify(r.response);
		const queued = guarded(() => pi.sendMessage(
			{
				customType: "coms-reply",
				content: `📬 coms reply from ${out.target_name} to msg_id ${out.msg_id}\n\n${body}`,
				display: true,
				details: { msg_id: out.msg_id, error: r.error ?? null },
			},
			{ deliverAs: "followUp", triggerTurn: true },
		));
		if (!queued) log("reply_undeliverable_locally", { msg_id: out.msg_id });
	}

	/** Queues a broadcast into this conversation; false if pi would not take it. */
	function deliverBroadcast(env: BroadcastEnvelope): boolean {
		return guarded(() => pi.sendMessage(
			{
				customType: "coms-broadcast",
				content: `📢 ${env.group} · ${env.sender_name}: ${env.message}\n\n`
					+ `No reply is required. To answer, message ${env.sender_name} with coms_send or the group with coms_broadcast.`,
				display: true,
				details: { msg_id: env.msg_id, group: env.group, sender: env.sender_name, sender_cwd: env.sender_cwd },
			},
			{ deliverAs: "followUp", triggerTurn: true },
		));
	}

	function settleOutbound(out: Outbound, result: Result): void {
		if (out.result) return;
		out.result = result;
		if (out.timer) clearTimeout(out.timer);
		out.timer = null;
		out.resolve(result);
		if (out.awaiting === 0) deliverReply(out);
	}

	async function sendResponse(msg: Inbound, response: unknown, error: string | null, self = identity!): Promise<void> {
		const env: ResponseEnvelope = {
			type: "response",
			msg_id: msg.msg_id,
			sender_session: self.session_id,
			sender_endpoint: self.endpoint,
			sender_name: self.name,
			timestamp: nowIso(),
			response,
			error,
		};
		await sendEnvelope(msg.sender_endpoint, env);
	}

	/** Tells the sender this message will not be answered, then forgets it. */
	async function failInbound(msg: Inbound, error: string, self = identity!): Promise<void> {
		inbound.delete(msg.msg_id);
		updateStatus();
		try {
			await sendResponse(msg, null, error, self);
			log("inbound_failed", { msg_id: msg.msg_id, error });
		} catch (e: any) {
			log("inbound_failed_undeliverable", { msg_id: msg.msg_id, error, reason: e?.message });
		}
	}

	// ━━ Socket handlers ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

	function answer(socket: net.Socket, record: object): void {
		try { socket.end(JSON.stringify(record) + "\n"); } catch { /* peer gone */ }
	}

	function handlePrompt(socket: net.Socket, env: PromptEnvelope): void {
		if (!identity) return answer(socket, { type: "nack", msg_id: env.msg_id, error: "receiver has left coms" });
		if (typeof env.prompt !== "string" || typeof env.sender_name !== "string") {
			return answer(socket, { type: "nack", msg_id: env.msg_id, error: "malformed prompt" });
		}
		if (inbound.has(env.msg_id)) return answer(socket, { type: "ack", msg_id: env.msg_id });
		const msg: Inbound = {
			msg_id: env.msg_id,
			sender_name: env.sender_name,
			sender_session: env.sender_session,
			sender_endpoint: env.sender_endpoint,
			response_schema: env.response_schema ?? null,
			delivered: false,
			reminded: false,
		};
		inbound.set(msg.msg_id, msg);
		try {
			deliverInbound(msg, env.prompt, env.sender_cwd ?? "?");
		} catch {
			inbound.delete(msg.msg_id);
			return answer(socket, { type: "nack", msg_id: env.msg_id, error: "receiver could not queue the message" });
		}
		answer(socket, { type: "ack", msg_id: env.msg_id });
		updateStatus();
		log("inbound_prompt", { msg_id: env.msg_id, sender: env.sender_name });
	}

	function handleResponse(socket: net.Socket, env: ResponseEnvelope): void {
		const out = outbound.get(env.msg_id);
		answer(socket, { type: "ack", msg_id: env.msg_id });
		if (!out || out.result) {
			log("orphan_response", { msg_id: env.msg_id });
			return;
		}
		settleOutbound(out, { response: env.response, error: env.error ?? null });
		log("outbound_settled", { msg_id: env.msg_id, error: env.error ?? null });
	}

	function handleBroadcast(socket: net.Socket, env: BroadcastEnvelope): void {
		const refuse = (error: string) => answer(socket, { type: "nack", msg_id: env.msg_id, error });
		if (!identity) return refuse("receiver has left coms");
		if (typeof env.group !== "string" || typeof env.message !== "string" || typeof env.sender_name !== "string") {
			return refuse("malformed broadcast");
		}
		if (!identity.groups.includes(env.group)) return refuse(`${identity.name} is not in ${env.group}`);
		if (!deliverBroadcast(env)) return refuse("receiver could not queue the broadcast");
		answer(socket, { type: "ack", msg_id: env.msg_id });
		log("inbound_broadcast", { msg_id: env.msg_id, group: env.group, sender: env.sender_name });
	}

	function handlePing(socket: net.Socket, env: Envelope): void {
		const card: AgentCard = {
			name: identity?.name ?? "unknown",
			purpose: identity?.purpose ?? "",
			model: modelId(),
			color: identity?.color ?? FALLBACK_PALETTE[0],
			context_used_pct: contextUsedPct(),
			queue_depth: inbound.size,
		};
		answer(socket, { type: "pong", msg_id: env.msg_id, agent_card: card });
	}

	async function connHandler(socket: net.Socket): Promise<void> {
		socket.on("error", () => socket.destroy());
		let parsed: any;
		try {
			parsed = JSON.parse(await readOneLine(socket, LINE_CAP_BYTES));
		} catch {
			return answer(socket, { type: "nack", msg_id: "", error: "malformed envelope" });
		}
		if (!parsed || typeof parsed.msg_id !== "string" || typeof parsed.sender_endpoint !== "string") {
			return answer(socket, { type: "nack", msg_id: parsed?.msg_id ?? "", error: "malformed envelope" });
		}
		try {
			if (parsed.type === "prompt") handlePrompt(socket, parsed);
			else if (parsed.type === "response") handleResponse(socket, parsed);
			else if (parsed.type === "ping") handlePing(socket, parsed);
			else if (parsed.type === "broadcast") handleBroadcast(socket, parsed);
			else answer(socket, { type: "nack", msg_id: parsed.msg_id, error: "unknown type" });
		} catch {
			answer(socket, { type: "nack", msg_id: parsed.msg_id, error: "internal error" });
		}
	}

	// ━━ Pool widget ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

	function poolRows(): PoolRow[] {
		if (!identity) return [];
		const rows: PoolRow[] = [];
		for (const [sid, card] of peerCards) {
			if (sid === identity.session_id) continue;
			rows.push({ ...card, pct: card.context_used_pct, pending: false, stale: card.staleCount >= 3 });
		}
		const seen = new Set(rows.map((r) => r.name));
		for (const entry of registry.read()) {
			if (entry.session_id === identity.session_id || !sharesGroup(entry, identity) || entry.explicit || peerCards.has(entry.session_id) || seen.has(entry.name)) continue;
			rows.push({ name: entry.name, model: entry.model, color: entry.color, purpose: entry.purpose, pct: null, pending: true, stale: false });
		}
		return rows;
	}

	function installPoolWidget(): void {
		if (!tui) return;
		guarded(() => {
			if (!currentCtx?.hasUI) return;
			currentCtx.ui.setWidget("coms-pool", (_tui: unknown, theme: any) => ({
				invalidate() {},
				render: (width: number) => renderPool(tui, poolRows(), identity, width, theme),
			}), { placement: "belowEditor" });
		});
	}

	function heartbeatStale(entry: RegistryEntry): boolean {
		const at = Date.parse(entry.heartbeat_at ?? entry.started_at);
		return Number.isNaN(at) || Date.now() - at > staleMs;
	}

	/**
	 * Pings a peer and removes its registry entry if it's gone: nothing listens
	 * on its socket, or it doesn't answer and its heartbeat is stale. A stale
	 * heartbeat alone isn't enough, since a sleeping laptop pauses every
	 * agent's heartbeat at once.
	 */
	async function pingPeer(entry: RegistryEntry): Promise<{ card: AgentCard | null; gone: boolean }> {
		if (!identity) return { card: null, gone: false };
		try {
			const pong = await sendEnvelope(entry.endpoint, {
				type: "ping",
				msg_id: ulid(),
				sender_session: identity.session_id,
				sender_endpoint: identity.endpoint,
				timestamp: nowIso(),
			}, pingTimeoutMs);
			return { card: pong?.type === "pong" ? pong.agent_card : null, gone: false };
		} catch (err) {
			if (isDeadEndpointError(err) || heartbeatStale(entry)) {
				registry.remove(entry);
				log("peer_removed", { session_id: entry.session_id, name: entry.name, reason: (err as any)?.code ?? "stale" });
				return { card: null, gone: true };
			}
			return { card: null, gone: false };
		}
	}

	/** Fails messages still waiting on a peer that is no longer registered. */
	function failOrphanedOutbound(liveSessions: Set<string>): void {
		for (const out of outbound.values()) {
			if (out.result || liveSessions.has(out.target_session)) continue;
			settleOutbound(out, { error: `${out.target_name} is no longer running` });
			log("outbound_orphaned", { msg_id: out.msg_id, target: out.target_name });
		}
	}

	async function refreshPool(): Promise<void> {
		const self = identity;
		if (!self) return;
		const others = peers();
		const pings = await Promise.all(others.map((p) => pingPeer(p)));
		// A leave or rejoin while pinging makes these results stale.
		if (identity !== self) return;
		const cards = pings.map((p) => p.card);
		// Read again rather than reuse `others`: a peer that joined during the
		// pings may already have been sent a message. Every live agent counts,
		// so a peer that left a shared group still gets to answer.
		const liveSessions = new Set(registry.live().map((e) => e.session_id));
		failOrphanedOutbound(liveSessions);
		let changed = false;
		const seen = new Set<string>();
		others.forEach((peer, i) => {
			const card = cards[i];
			if (!card || peer.explicit) return;
			seen.add(peer.session_id);
			const next = { ...card, staleCount: 0 };
			const prev = peerCards.get(peer.session_id);
			if (!prev || JSON.stringify(prev) !== JSON.stringify(next)) {
				peerCards.set(peer.session_id, next);
				changed = true;
			}
		});
		// A peer whose registry entry is gone is dead, and one no longer in a
		// shared group is out of view. One that is still registered but not
		// answering is shown as stale for a while first.
		const inView = new Set(others.map((e) => e.session_id));
		for (const [sid, card] of peerCards) {
			if (seen.has(sid)) continue;
			if (!liveSessions.has(sid) || !inView.has(sid) || ++card.staleCount > 6) peerCards.delete(sid);
			changed = true;
		}
		if (changed) installPoolWidget();
	}

	function writeRegistryEntry(): void {
		if (!identity) return;
		const entry: RegistryEntry = {
			session_id: identity.session_id,
			name: identity.name,
			purpose: identity.purpose,
			model: modelId(),
			color: identity.color,
			pid: process.pid,
			endpoint: identity.endpoint,
			cwd: identity.cwd,
			started_at: identity.started_at,
			explicit: identity.explicit,
			version: 3,
			groups: identity.groups,
			context_used_pct: contextUsedPct(),
			queue_depth: inbound.size,
			heartbeat_at: nowIso(),
		};
		registry.write(entry);
	}

	// ━━ Lifecycle ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

	const TOOL_NAMES = [
		"coms_list", "coms_send", "coms_reply", "coms_await",
		"coms_groups", "coms_group_join", "coms_group_leave", "coms_broadcast",
	];
	const VALID_ID = /^[A-Za-z0-9_-]{1,32}$/;

	function flag(name: string): string | undefined {
		const v = pi.getFlag(name);
		return typeof v === "string" && v.length > 0 ? v : undefined;
	}

	/** The coms tools are only offered to the model while this session is joined. */
	function setToolsActive(active: boolean): void {
		guarded(() => {
			const current: string[] = pi.getActiveTools();
			pi.setActiveTools(active
				? [...new Set([...current, ...TOOL_NAMES])]
				: current.filter((t) => !TOOL_NAMES.includes(t)));
		});
	}

	/** A valid group name, lowercased: a case-insensitive file system can't tell Build from build. */
	function groupName(name: unknown): string {
		const plain = typeof name === "string" ? name.trim() : name;
		if (typeof plain !== "string" || !VALID_ID.test(plain)) {
			throw new Error(`group "${name}" may only use letters, numbers, - and _ (max 32)`);
		}
		return plain.toLowerCase();
	}

	/** Groups from a comma-separated flag or a list; undefined when none are given. */
	function groupList(value: unknown): string[] | undefined {
		const items = Array.isArray(value) ? value : typeof value === "string" ? value.split(",") : [];
		const names = items.map((g) => String(g).trim()).filter(Boolean);
		return names.length > 0 ? [...new Set(names.map(groupName))] : undefined;
	}

	/** Turns a borrowed name such as "Code Reviewer" into a valid one ("Code-Reviewer"). */
	function tidyName(name: string | undefined): string | undefined {
		const tidy = name?.replace(/[^A-Za-z0-9_-]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 32);
		return tidy || undefined;
	}

	// The name asked for, recorded so a resume gets it back once a clash has gone.
	let requestedName = "";

	// Bumped by every join and by shutdown, so a join still waiting on the
	// socket or on leaving its old identity can tell it has been superseded.
	let joinGeneration = 0;
	let joinsInFlight = 0;
	/** Thrown by a join that a later join, a leave or a shutdown has cancelled. */
	class Superseded extends Error {
		constructor() {
			super("join cancelled by a later join, a leave or shutdown");
		}
	}

	/**
	 * Opens this session's socket, registers it and records the membership in
	 * the session. Values not given keep the current identity's when already
	 * joined (so `/coms join newname` is a rename), else fall back to the
	 * system prompt's frontmatter, then to defaults.
	 */
	async function join(ctx: any, opts: JoinOptions = {}): Promise<void> {
		joinsInFlight++;
		try {
			await joinNow(ctx, opts);
		} finally {
			joinsInFlight--;
		}
	}

	async function joinNow(ctx: any, opts: JoinOptions): Promise<void> {
		const generation = ++joinGeneration;
		const fm = frontmatterFromArgv(process.argv);
		const session_id = ulid();
		const groups = groupList(opts.groups) ?? identity?.groups ?? ["default"];
		const purpose = opts.purpose ?? identity?.purpose ?? fm.description ?? "";
		const typedName = opts.name;
		if (typedName !== undefined && !VALID_ID.test(typedName)) {
			throw new Error(`name "${typedName}" may only use letters, numbers, - and _ (max 32)`);
		}
		const desired = typedName ?? identity?.name ?? tidyName(fm.name) ?? `agent-${session_id.slice(-6).toLowerCase()}`;
		if (identity) await leave(`${identity.name} left coms before replying`);
		if (generation !== joinGeneration) throw new Superseded();

		const name = registry.uniqueName(desired);
		const endpoint = makeEndpoint(comsDir, session_id);
		fs.mkdirSync(comsDir, { recursive: true, mode: 0o700 });
		fs.chmodSync(comsDir, 0o700);
		if (process.platform !== "win32") fs.mkdirSync(path.join(comsDir, "sockets"), { recursive: true, mode: 0o700 });
		const bound = await bindEndpoint(endpoint, (socket) => void connHandler(socket));
		if (generation !== joinGeneration) {
			bound.close();
			throw new Superseded();
		}
		server = bound;

		identity = {
			session_id,
			name,
			purpose,
			color: [flag("coms-color"), fm.color].find(isValidHex) ?? fallbackColor(session_id),
			groups,
			explicit: pi.getFlag("coms-explicit") === true,
			cwd: ctx.cwd ?? process.cwd(),
			endpoint,
			started_at: nowIso(),
		};
		requestedName = desired;
		try {
			writeRegistryEntry();
		} catch (err) {
			server.close();
			server = null;
			identity = null;
			throw err;
		}
		recordJoined();
		if (name !== desired) log("name_collision", { desired, assigned: name });
		log("join", { session_id, name, groups });

		setToolsActive(true);
		updateStatus();
		installPoolWidget();
		pingTimer = setInterval(() => void refreshPool().catch(() => {}), pingIntervalMs);
		pingTimer.unref?.();
		keepaliveTimer = setInterval(() => { try { writeRegistryEntry(); } catch { /* best-effort */ } }, KEEPALIVE_INTERVAL_MS);
		keepaliveTimer.unref?.();
		void refreshPool().catch(() => {});
	}

	/**
	 * Unregisters and closes the socket, then fails unanswered messages back
	 * to their senders with `reason`. Teardown happens before any await, so no
	 * message can arrive mid-leave and a second leave finds nothing to do.
	 * Replies to messages this session sent can no longer arrive; those are
	 * dropped.
	 */
	async function leave(reason: string): Promise<void> {
		const self = identity;
		if (!self) return;
		identity = null;
		if (pingTimer) clearInterval(pingTimer);
		if (keepaliveTimer) clearInterval(keepaliveTimer);
		pingTimer = keepaliveTimer = null;
		server?.close();
		server = null;
		registry.remove(self);
		log("leave", { session_id: self.session_id });
		for (const out of outbound.values()) {
			if (out.timer) clearTimeout(out.timer);
			if (!out.result) {
				out.result = { error: "this session left coms" };
				out.resolve(out.result);
			}
		}
		outbound.clear();
		peerCards.clear();
		guarded(() => {
			if (!currentCtx?.hasUI) return;
			currentCtx.ui.setWidget("coms-pool", undefined);
			currentCtx.ui.setStatus("coms", undefined);
		});
		setToolsActive(false);
		const unanswered = [...inbound.values()];
		await Promise.all(unanswered.map((m) => failInbound(m, reason, self)));
	}

	// Membership is recorded in the session itself (as a custom entry the model
	// never sees), so it belongs to the conversation: /reload, /resume and
	// pi -c rejoin a conversation that was joined, and /new starts out. Each
	// record carries the session id it was written in, so a fork (/fork,
	// /clone, pi --fork), which copies the records but gets a new id, starts
	// out too.
	// Records written before groups existed have a `project` instead, which
	// becomes the only group.
	type Membership = { session_id?: string } & (
		| { joined: true; name: string; purpose: string; groups?: string[]; project?: string }
		| { joined: false }
	);

	/** Notify, unless pi replaced the session while the command was waiting: its ctx then throws. */
	function say(ctx: any, text: string, level: "info" | "warning" | "error"): void {
		try {
			ctx.ui?.notify?.(text, level);
		} catch { /* stale ctx */ }
	}

	function recordMembership(m: Membership): void {
		guarded(() => pi.appendEntry("coms-membership", { ...m, session_id: currentCtx?.sessionManager?.getSessionId?.() }));
	}

	function recordJoined(): void {
		if (!identity) return;
		recordMembership({
			joined: true,
			name: requestedName,
			purpose: identity.purpose,
			groups: [...identity.groups],
		});
	}

	// Reads every entry, not just the current branch: membership belongs to
	// the running session, so moving around with /tree doesn't change it.
	function lastMembership(ctx: any): Membership | undefined {
		const sessionId = ctx.sessionManager?.getSessionId?.();
		let last: Membership | undefined;
		for (const entry of ctx.sessionManager?.getEntries?.() ?? []) {
			if (entry.type === "custom" && entry.customType === "coms-membership" && entry.data?.session_id === sessionId) {
				last = entry.data;
			}
		}
		return last;
	}

	// The --coms flags only apply when pi starts; after /new the session is a
	// fresh agent and joins with /coms join. pi -c and pi --resume count as
	// resuming.
	pi.on("session_start", async (event: any, ctx: any) => {
		currentCtx = ctx;
		if (identity) return;
		const reason = event?.reason ?? "startup";
		const last = lastMembership(ctx);
		const recorded = last?.joined ? (last.groups ?? (last.project ? [last.project] : undefined)) : undefined;
		const fromFlags = reason === "startup" && (pi.getFlag("coms") === true || !!flag("coms-name"));
		if (!fromFlags && !last?.joined) return;
		try {
			// pi -c with flags: a flag wins, else the conversation's groups carry over
			const opts: JoinOptions = fromFlags
				? { name: flag("coms-name"), purpose: flag("coms-purpose"), groups: groupList(flag("coms-group") ?? flag("coms-project")) ?? groupList(recorded) }
				: { name: (last as any).name, purpose: (last as any).purpose, groups: groupList(recorded) };
			await join(ctx, opts);
		} catch (err: any) {
			if (err instanceof Superseded) return;
			say(ctx, `📡 coms: could not join — ${err?.message ?? err}`, "error");
		}
	});

	// A message has reached the model once pi emits it; only then can the agent
	// be expected to answer it.
	pi.on("message_end", async (event: any) => {
		const m = event?.message;
		if (m?.role !== "custom") return;
		if (m.customType === "coms-inbound") {
			const msg = inbound.get(m.details?.msg_id);
			if (msg) msg.delivered = true;
		}
	});

	// Before going idle, remind the agent once about messages it has read but
	// not answered.
	pi.on("agent_before_settle", async (event: any) => {
		const unanswered = [...inbound.values()].filter((m) => m.delivered && !m.reminded);
		if (unanswered.length === 0) return;
		for (const m of unanswered) m.reminded = true;
		const list = unanswered.map((m) => `${m.msg_id} from ${m.sender_name}`).join(", ");
		return {
			entries: [...(event.entries ?? []), {
				type: "custom_message",
				customType: "coms-reminder",
				content: `You have not answered coms message(s): ${list}. Call coms_reply for each now. `
					+ "Your normal replies are not sent to peers. If you cannot help, use coms_reply to say so.",
				display: true,
			}],
			continue: true,
		};
	});

	// A run that ignored its reminder fails the message so the sender is not
	// left waiting. An aborted run leaves messages pending for the next run.
	pi.on("agent_settled", async (event: any) => {
		for (const m of [...inbound.values()]) {
			if (!m.delivered || !m.reminded) continue;
			if (event?.aborted) m.reminded = false;
			else await failInbound(m, `${identity?.name ?? "receiver"} finished its turn without replying`);
		}
	});

	pi.on("session_shutdown", async () => {
		joinGeneration++;
		for (const unsubscribe of eventUnsubscribers.splice(0)) {
			try { unsubscribe(); } catch { /* bus already gone */ }
		}
		// leave() tears down synchronously, then waits on the senders of
		// unanswered messages; pi and ctx must not be touched once it returns.
		const leaving = identity ? leave(`${identity.name} shut down before replying`) : Promise.resolve();
		disposed = true;
		await leaving;
	});

	// ━━ Tools ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

	function requireIdentity() {
		if (!identity) throw new Error("coms is off in this session; the user can turn it on with /coms join");
		return identity;
	}

	pi.registerTool({
		name: "coms_list",
		defaultActive: false,
		label: "Coms List",
		description: "List the agents you share a coms group with, with their groups, purpose, model and context usage.",
		promptSnippet: "List peer pi agents you can message with coms_send",
		parameters: {
			type: "object",
			properties: {
				include_explicit: { type: "boolean", description: "Include agents hidden with --coms-explicit." },
			},
		},
		async execute(_id: string, params: any) {
			const self = requireIdentity();
			const entries = peers().filter((e) => params.include_explicit || !e.explicit);
			const cards = (await Promise.all(entries.map((e) => pingPeer(e)))).map((p) => p.card);
			const agents = entries.map((e, i) => ({
				name: e.name,
				session_id: e.session_id,
				groups: e.groups.filter((g) => self.groups.includes(g)),
				purpose: e.purpose,
				model: cards[i]?.model ?? e.model,
				cwd: e.cwd,
				alive: cards[i] != null,
				context_used_pct: cards[i]?.context_used_pct ?? null,
			}));
			const lines = agents.map((a) =>
				`${a.alive ? "●" : "✗"} ${a.name} [${a.groups.join(", ")}] (${a.model}) ${a.context_used_pct ?? "?"}% · ${a.cwd}${a.purpose ? ` — ${a.purpose}` : ""}`
			);
			return {
				content: text(agents.length === 0 ? `No peer agents in ${self.groups.join(", ")}.` : `${agents.length} peer(s):\n${lines.join("\n")}`),
				details: { agents, groups: self.groups },
			};
		},
		...renderers?.coms_list,
	});

	pi.registerTool({
		name: "coms_send",
		defaultActive: false,
		label: "Coms Send",
		description:
			"Send a message to a peer agent. Returns a msg_id once the peer has queued it. "
			+ "The peer's reply arrives later as a 'coms reply' message in this conversation.",
		promptSnippet: "Send a message to a peer pi agent; its reply arrives as a message",
		promptGuidelines: [
			"Replies to coms_send arrive automatically as 'coms reply' messages. Call coms_await only when you cannot continue without the answer.",
		],
		parameters: {
			type: "object",
			properties: {
				target: { type: "string", description: "Peer name from coms_list." },
				message: { type: "string", description: "The message to send." },
				response_schema: { type: "object", description: "Optional JSON Schema the reply must match." },
			},
			required: ["target", "message"],
		},
		async execute(_id: string, params: any) {
			const self = requireIdentity();
			const target = registry.resolve(params.target);
			if (!target || !sharesGroup(target, self)) {
				throw new Error(`no live agent named "${params.target}" in your groups (${self.groups.join(", ")}); call coms_list to see peers`);
			}
			if (target.session_id === self.session_id) throw new Error("cannot message yourself");

			const msg_id = ulid();
			let resolve!: (r: Result) => void;
			const out: Outbound = {
				msg_id,
				target_name: target.name,
				target_session: target.session_id,
				created_at: nowIso(),
				promise: new Promise<Result>((r) => { resolve = r; }),
				resolve: (r) => resolve(r),
				timer: null,
				awaiting: 0,
			};
			// Registered before sending so an instant reply still finds it.
			outbound.set(msg_id, out);
			const env: PromptEnvelope = {
				type: "prompt",
				msg_id,
				sender_session: self.session_id,
				sender_endpoint: self.endpoint,
				sender_name: self.name,
				sender_cwd: self.cwd,
				timestamp: nowIso(),
				prompt: params.message,
				response_schema: params.response_schema ?? null,
			};
			try {
				await sendEnvelope(target.endpoint, env);
			} catch (err: any) {
				outbound.delete(msg_id);
				if (isDeadEndpointError(err)) {
					registry.remove(target);
					throw new Error(`${target.name} is no longer running`);
				}
				throw new Error(`${target.name} did not accept the message: ${err?.message ?? err}`);
			}
			out.timer = setTimeout(() => settleOutbound(out, { error: `no reply from ${target.name} within ${Math.round(timeoutMs / 1000)}s` }), timeoutMs);
			out.timer.unref?.();
			log("outbound_prompt", { msg_id, target: target.name });
			return {
				content: text(`Sent to ${target.name} (msg_id ${msg_id}). The reply will arrive as a 'coms reply' message.`),
				details: { msg_id, target: target.name, target_session: target.session_id },
			};
		},
		...renderers?.coms_send,
	});

	pi.registerTool({
		name: "coms_reply",
		defaultActive: false,
		label: "Coms Reply",
		description: "Answer a coms message. This is the only way a reply reaches the sender.",
		promptSnippet: "Answer a coms message from a peer agent by msg_id",
		promptGuidelines: [
			"When a 'coms message' arrives, answer it with coms_reply using its msg_id. Your normal assistant text is never sent to the sender.",
			"Call coms_reply exactly once per coms message. If you cannot help, use coms_reply to say why.",
		],
		parameters: {
			type: "object",
			properties: {
				msg_id: { type: "string", description: "msg_id of the coms message you are answering." },
				response: { type: "string", description: "Your reply. JSON text when the message asked for a schema." },
			},
			required: ["msg_id", "response"],
		},
		async execute(_id: string, params: any) {
			requireIdentity();
			const msg = inbound.get(params.msg_id);
			if (!msg) throw new Error(`no unanswered coms message with msg_id ${params.msg_id}`);
			let response: unknown = params.response;
			if (msg.response_schema) {
				try {
					response = JSON.parse(params.response);
				} catch {
					throw new Error("this message asked for JSON; send the response as valid JSON text");
				}
			}
			inbound.delete(msg.msg_id);
			updateStatus();
			try {
				await sendResponse(msg, response, null);
			} catch (err: any) {
				log("reply_undeliverable", { msg_id: msg.msg_id, reason: err?.message });
				throw new Error(`${msg.sender_name} is no longer reachable; the reply was not delivered`);
			}
			log("reply_sent", { msg_id: msg.msg_id, target: msg.sender_name });
			return { content: text(`Reply sent to ${msg.sender_name}.`), details: { msg_id: msg.msg_id, target: msg.sender_name } };
		},
		...renderers?.coms_reply,
	});

	pi.registerTool({
		name: "coms_await",
		defaultActive: false,
		label: "Coms Await",
		description: "Wait for the reply to a message sent with coms_send.",
		parameters: {
			type: "object",
			properties: {
				msg_id: { type: "string", description: "msg_id returned by coms_send." },
				timeout_ms: { type: "number", description: "How long to wait (default: until the message times out)." },
			},
			required: ["msg_id"],
		},
		async execute(_id: string, params: any, signal?: AbortSignal) {
			const out = outbound.get(params.msg_id);
			if (!out) throw new Error(`unknown msg_id ${params.msg_id}`);
			let result = out.result;
			if (!result) {
				out.awaiting++;
				let timer: ReturnType<typeof setTimeout> | undefined;
				let onAbort: (() => void) | undefined;
				try {
					result = await Promise.race([
						out.promise,
						new Promise<Result>((resolve) => {
							const ms = params.timeout_ms > 0 ? params.timeout_ms : timeoutMs;
							timer = setTimeout(() => resolve({ error: "still waiting; the reply will arrive as a message" }), ms);
						}),
						new Promise<Result>((resolve) => {
							onAbort = () => resolve({ error: "aborted; the reply will arrive as a message" });
							if (signal?.aborted) onAbort();
							else signal?.addEventListener("abort", onAbort, { once: true });
						}),
					]);
				} finally {
					clearTimeout(timer);
					if (onAbort) signal?.removeEventListener("abort", onAbort);
					out.awaiting--;
				}
			}
			if (result.error) return { content: text(`error: ${result.error}`), details: { error: result.error } };
			return { content: text(stringify(result.response)), details: { response: result.response } };
		},
		...renderers?.coms_await,
	});

	// ━━ Groups ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

	/** Membership is part of the registry entry and the session record, so both are rewritten. */
	function setGroups(groups: string[]): void {
		const self = identity!;
		const previous = self.groups;
		self.groups = groups;
		try {
			writeRegistryEntry();
		} catch (err) {
			self.groups = previous;
			throw err;
		}
		recordJoined();
		updateStatus();
		installPoolWidget();
		void refreshPool().catch(() => {});
	}

	/** Joins a group, which exists once anyone is in it; false if already a member. */
	function joinGroup(given: string): boolean {
		const self = requireIdentity();
		const group = groupName(given);
		if (self.groups.includes(group)) return false;
		setGroups([...self.groups, group]);
		log("group_joined", { group });
		return true;
	}

	function leaveGroup(given: string): void {
		const self = requireIdentity();
		const group = groupName(given);
		if (!self.groups.includes(group)) throw new Error(`you are not in ${group}`);
		if (self.groups.length === 1) throw new Error(`${group} is your only group; join another first, or leave coms with /coms leave`);
		setGroups(self.groups.filter((g) => g !== group));
		log("group_left", { group });
	}

	/** Every group with a live member, with its members, read fresh. */
	function listGroups() {
		const self = requireIdentity();
		const members = new Map<string, string[]>();
		for (const e of registry.live()) {
			if (e.explicit && e.session_id !== self.session_id) continue;
			for (const g of e.groups) members.set(g, [...(members.get(g) ?? []), e.name]);
		}
		return [...members].sort(([a], [b]) => a.localeCompare(b))
			.map(([name, names]) => ({ name, members: names.sort(), joined: self.groups.includes(name) }));
	}

	function formatGroups(groups: ReturnType<typeof listGroups>): string {
		return groups.map((g) => `${g.joined ? "●" : "○"} ${g.name} · ${g.members.join(", ")}`).join("\n");
	}

	pi.registerTool({
		name: "coms_groups",
		defaultActive: false,
		label: "Coms Groups",
		description: "List the coms groups on this machine with their live members. ● marks the ones you are in.",
		promptSnippet: "List coms groups you can join or broadcast to",
		parameters: { type: "object", properties: {} },
		async execute() {
			const groups = listGroups();
			return { content: text(formatGroups(groups)), details: { groups } };
		},
		...renderers?.coms_groups,
	});

	pi.registerTool({
		name: "coms_group_join",
		defaultActive: false,
		label: "Coms Group Join",
		description: "Join a coms group, creating it if nobody is in it yet. You can then message its members and broadcast to it. Names use letters, numbers, - and _ (max 32).",
		promptSnippet: "Join or create a coms group",
		parameters: {
			type: "object",
			properties: { name: { type: "string", description: "Group name, e.g. biowai-build." } },
			required: ["name"],
		},
		async execute(_id: string, params: any) {
			const joined = joinGroup(params.name);
			const group = groupName(params.name);
			return { content: text(joined ? `Joined ${group}.` : `Already in ${group}.`), details: { group } };
		},
		...renderers?.coms_group,
	});

	pi.registerTool({
		name: "coms_group_leave",
		defaultActive: false,
		label: "Coms Group Leave",
		description: "Leave a coms group. You stop receiving its broadcasts, and its members can no longer message you unless you share another group.",
		parameters: {
			type: "object",
			properties: { name: { type: "string", description: "Group name." } },
			required: ["name"],
		},
		async execute(_id: string, params: any) {
			leaveGroup(params.name);
			const group = groupName(params.name);
			return { content: text(`Left ${group}.`), details: { group } };
		},
		...renderers?.coms_group,
	});

	pi.registerTool({
		name: "coms_broadcast",
		defaultActive: false,
		label: "Coms Broadcast",
		description: "Send a message to every other member of a coms group you are in. No reply is expected.",
		promptSnippet: "Broadcast a message to a coms group",
		promptGuidelines: [
			"A coms broadcast needs no acknowledgement. Answer one only when you have something to add.",
		],
		parameters: {
			type: "object",
			properties: {
				group: { type: "string", description: "Group name; may be left out when you are in only one group." },
				message: { type: "string", description: "The message to broadcast." },
			},
			required: ["message"],
		},
		async execute(_id: string, params: any) {
			const self = requireIdentity();
			if (params.group === undefined && self.groups.length > 1) {
				throw new Error(`you are in several groups (${self.groups.join(", ")}); say which with group`);
			}
			const group = params.group === undefined ? self.groups[0] : groupName(params.group);
			if (!self.groups.includes(group)) throw new Error(`you are not in ${group}; join it with coms_group_join first`);

			const msg_id = ulid();
			const env: BroadcastEnvelope = {
				type: "broadcast",
				msg_id,
				sender_session: self.session_id,
				sender_endpoint: self.endpoint,
				sender_name: self.name,
				sender_cwd: self.cwd,
				timestamp: nowIso(),
				group,
				message: params.message,
			};
			const members = registry.live().filter((e) => e.session_id !== self.session_id && e.groups.includes(group));
			const outcomes = await Promise.all(members.map(async (m) => {
				try {
					await sendEnvelope(m.endpoint, env);
					return { name: m.name, error: null as string | null };
				} catch (err: any) {
					if (isDeadEndpointError(err)) {
						registry.remove(m);
						return { name: m.name, error: "no longer running" };
					}
					return { name: m.name, error: String(err?.message ?? err) };
				}
			}));
			const delivered = outcomes.filter((o) => !o.error).map((o) => o.name);
			const failed = outcomes.filter((o) => o.error).map((o) => ({ name: o.name, error: o.error! }));
			log("outbound_broadcast", { msg_id, group, delivered: delivered.length, failed: failed.length });
			const missed = failed.length > 0 ? ` Not reached: ${failed.map((f) => `${f.name} (${f.error})`).join(", ")}.` : "";
			const summary = members.length === 0
				? `Broadcast to ${group}, but nobody else is in it.`
				: `Broadcast to ${group}: ${delivered.length} of ${members.length} member(s) got it.${missed}`;
			return { content: text(summary), details: { msg_id, group, delivered, failed } };
		},
		...renderers?.coms_broadcast,
	});

	// ━━ Other extensions ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

	// pi.events is shared by every extension in the process. Handlers are
	// unsubscribed at session_shutdown, so a stale instance never answers.
	function onEvent(channel: string, handler: (data: any) => void): void {
		const unsubscribe = pi.events?.on?.(channel, handler);
		if (typeof unsubscribe === "function") eventUnsubscribers.push(unsubscribe);
	}

	/** pi-mini-coms:identity {reply(info)}: answered synchronously, null when not joined. */
	onEvent("pi-mini-coms:identity", (data) => {
		if (disposed || typeof data?.reply !== "function") return;
		data.reply(identity ? { name: identity.name, groups: [...identity.groups], session_id: identity.session_id } : null);
	});

	/** pi-mini-coms:join {name?, groups?, purpose?, done?(err|null)}: joins as /coms join would. */
	onEvent("pi-mini-coms:join", (data) => {
		if (disposed) return;
		const done = (err: Error | null) => {
			if (typeof data?.done !== "function") return;
			try { data.done(err); } catch { /* the caller's problem */ }
		};
		const opts: JoinOptions = {};
		for (const key of ["name", "purpose"] as const) {
			if (typeof data?.[key] === "string") opts[key] = data[key];
		}
		let groups: string[] | undefined;
		try {
			groups = groupList(data?.groups);
		} catch (err: any) {
			return done(err);
		}
		if (groups) opts.groups = groups;
		join(currentCtx ?? {}, opts).then(
			() => done(null),
			(err) => done(err instanceof Error ? err : new Error(String(err))),
		);
	});

	/** Splits command arguments on whitespace, keeping quoted strings together. */
	function parseArgs(args: string): string[] {
		return [...(args ?? "").matchAll(/"([^"]*)"|'([^']*)'|(\S+)/g)].map((m) => m[1] ?? m[2] ?? m[3]);
	}

	function parseJoin(tokens: string[]): JoinOptions {
		const opts: JoinOptions = {};
		for (let i = 0; i < tokens.length; i++) {
			const t = tokens[i];
			if (t === "--group" || t === "--project" || t === "--purpose") {
				const value = tokens[++i];
				if (value === undefined) throw new Error(`${t} needs a value`);
				if (t === "--purpose") opts.purpose = value;
				else opts.groups = groupList(value);
			} else if (t.startsWith("--")) {
				throw new Error(`unknown option ${t}`);
			} else if (opts.name === undefined) {
				opts.name = t;
			} else {
				throw new Error(`unexpected "${t}"; quote a purpose with spaces`);
			}
		}
		return opts;
	}

	/** /coms group join|leave <name> */
	function groupCommand(tokens: string[]): string {
		const [action, name, ...rest] = tokens;
		if (!["join", "leave"].includes(action) || name === undefined || rest.length > 0) {
			throw new Error("usage: /coms group join|leave <name>");
		}
		if (action === "join") return joinGroup(name) ? `📡 joined ${groupName(name)}` : `📡 already in ${groupName(name)}`;
		leaveGroup(name);
		return `📡 left ${groupName(name)}`;
	}

	function describe(): string {
		if (!identity) return "📡 coms is off in this session. Join with /coms join [name] [--group a,b] [--purpose \"…\"]";
		const waiting = [...outbound.values()].filter((o) => !o.result).map((o) => `→ waiting on ${o.target_name} (${o.msg_id})`);
		const unanswered = [...inbound.values()].map((m) => `← unanswered from ${m.sender_name} (${m.msg_id})`);
		return [`📡 ${identity.name} · groups: ${identity.groups.join(", ")} · ${peerCards.size} peer(s)`, ...waiting, ...unanswered].join("\n");
	}

	/** Completes the subcommand, then a group action, then a group name. */
	function completeArgs(prefix: string): string[] {
		const words = prefix.trimStart().split(/\s+/);
		const last = words.at(-1) ?? "";
		const before = words.slice(0, -1).join(" ");
		const offer = (options: string[]) => options
			.filter((o) => o.startsWith(last) && o !== last)
			.map((o) => (before ? `${before} ${o}` : o));
		if (words.length === 1) return offer(["join", "leave", "groups", "group"]);
		if (words[0] !== "group") return [];
		if (words.length === 2) return offer(["join", "leave"]);
		if (words.length !== 3 || !identity) return [];
		if (words[1] === "leave") return offer(identity.groups);
		if (words[1] === "join") return offer(listGroups().filter((g) => !g.joined).map((g) => g.name));
		return [];
	}

	pi.registerCommand("coms", {
		description: "Show coms status, or join/leave: /coms join [name] [--group a,b] [--purpose \"…\"] · /coms leave"
			+ " · /coms groups · /coms group join|leave <name>",
		// An exact match offers nothing, so Enter submits instead of accepting it.
		getArgumentCompletions: (prefix: string) => {
			const items = completeArgs(prefix).map((value) => ({ value, label: value.split(" ").at(-1)! }));
			return items.length > 0 ? items : null;
		},
		handler: async (args: string, ctx: any) => {
			currentCtx = ctx;
			const [sub, ...rest] = parseArgs(args);
			try {
				if (sub === "join") {
					await join(ctx, parseJoin(rest));
					say(ctx, `📡 joined coms as ${identity!.name} in ${identity!.groups.join(", ")}`, "info");
				} else if (sub === "leave") {
					if (!identity && joinsInFlight === 0) return say(ctx, "coms is already off in this session", "info");
					// Also cancels a join that is still in progress, which has no identity yet.
					joinGeneration++;
					const name = identity?.name;
					recordMembership({ joined: false });
					if (name) await leave(`${name} left coms before replying`);
					say(ctx, name ? `📡 ${name} left coms` : "📡 left coms", "info");
				} else if (sub === undefined) {
					if (identity) await refreshPool();
					say(ctx, describe(), "info");
				} else if (sub === "groups") {
					say(ctx, identity ? formatGroups(listGroups()) : describe(), "info");
				} else if (sub === "group") {
					say(ctx, groupCommand(rest), "info");
				} else {
					say(ctx, `unknown subcommand "${sub}"; use /coms, /coms join, /coms leave, /coms groups or /coms group`, "warning");
				}
			} catch (err: any) {
				// Whatever cancelled the join has already told the user what happened.
				if (err instanceof Superseded) return;
				say(ctx, `📡 coms: ${err?.message ?? err}`, "error");
			}
		},
	});

	// Exposed for tests.
	return {
		get identity() { return identity; },
		inbound,
		outbound,
		poolRows,
	};
}
