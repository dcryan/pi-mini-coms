// coms: peer-to-peer messaging between pi sessions on the same machine.
//
// Every message gets an id. The receiver answers by calling coms_reply with
// that id, so a reply can only ever go to the message it answers. Replies the
// sender is not blocking on are delivered back into its conversation.
//
// Channels are named groups inside a project. A post to a channel is a
// broadcast: every other live member gets it, and nobody owes an answer.

import * as crypto from "node:crypto";
import * as fs from "node:fs";
import type * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { type ChannelInfo, createRegistry, type RegistryEntry } from "./registry.ts";
import { type PoolRow, renderPool, toolRenderers, type TuiDeps } from "./render.ts";
import { bindEndpoint, isDeadEndpointError, LINE_CAP_BYTES, makeEndpoint, nowIso, readOneLine, sendEnvelope, ulid } from "./transport.ts";

export interface ComsOptions {
	comsDir?: string;
	maxHops?: number;
	/** Posts reach every member, so a chain of posts fans out; it is cut off much sooner than a chain of messages. */
	maxPostHops?: number;
	timeoutMs?: number;
	pingIntervalMs?: number;
	pingTimeoutMs?: number;
	/** A heartbeat older than this, plus a failed ping, means the agent is hung. */
	staleMs?: number;
	tui?: TuiDeps;
}

interface Envelope {
	type: "prompt" | "response" | "ping" | "post";
	msg_id: string;
	sender_session: string;
	sender_endpoint: string;
	hops: number;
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

interface PostEnvelope extends Envelope {
	type: "post";
	channel: string;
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
	project?: string;
	purpose?: string;
	/** Channels to be in after joining; defaults to the current ones when the project stays the same. */
	channels?: string[];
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
	hops: number;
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
	hops: number;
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
	const maxHops = options.maxHops ?? (Number(process.env.PI_COMS_MAX_HOPS) || 8);
	const maxPostHops = Math.min(maxHops, options.maxPostHops ?? (Number(process.env.PI_COMS_MAX_POST_HOPS) || 3));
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
	pi.registerFlag("coms-project", { description: "coms project; agents only see and message agents in the same project", type: "string" });
	pi.registerFlag("coms-color", { description: "coms agent color as #RRGGBB", type: "string" });
	pi.registerFlag("coms-explicit", { description: "Hide this agent from discovery; peers must address it by exact name", type: "boolean", default: false });

	let identity: {
		session_id: string;
		name: string;
		purpose: string;
		color: string;
		project: string;
		explicit: boolean;
		cwd: string;
		endpoint: string;
		started_at: string;
		/** Channels this agent is in, in the order it joined them. */
		channels: string[];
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
	// Hops of the replies and posts delivered during the current run, by
	// msg_id; cleared when the run settles.
	const chainedHops = new Map<string, number>();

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

	function channelTags(channels: string[]): string {
		return channels.map((c) => `#${c}`).join(" ");
	}

	function updateStatus(): void {
		const self = identity;
		if (!self) return;
		const channels = self.channels.length > 0 ? ` · ${channelTags(self.channels)}` : "";
		const unanswered = inbound.size > 0 ? ` · ${inbound.size} unanswered` : "";
		guarded(() => {
			if (currentCtx?.hasUI) currentCtx.ui.setStatus("coms", `📡 ${self.name}@${self.project}${channels}${unanswered}`);
		});
	}

	/**
	 * Hop count for a message sent now. A send made while handling a message
	 * continues that message's chain; replies count as a hop, so two agents
	 * bouncing messages back and forth also hit the limit. Posts chain the
	 * same way, so agents answering each other's posts hit it too.
	 */
	function chainHops(onBehalfOf?: string): number {
		if (onBehalfOf) {
			const parent = inbound.get(onBehalfOf)?.hops ?? chainedHops.get(onBehalfOf);
			if (parent !== undefined) return parent + 1;
		}
		const active = [
			...[...inbound.values()].filter((i) => i.delivered).map((i) => i.hops),
			...chainedHops.values(),
		];
		return active.length === 0 ? 0 : Math.max(...active) + 1;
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
				details: { msg_id: out.msg_id, hops: out.hops + 1, error: r.error ?? null },
			},
			{ deliverAs: "followUp", triggerTurn: true },
		));
		if (!queued) log("reply_undeliverable_locally", { msg_id: out.msg_id });
	}

	/** Queues a channel post into this conversation; false if pi would not take it. */
	function deliverPost(env: PostEnvelope): boolean {
		return guarded(() => pi.sendMessage(
			{
				customType: "coms-post",
				content: `📢 #${env.channel} · ${env.sender_name}: ${env.message}\n\n`
					+ `No reply is required. If you have something #${env.channel} needs, answer it with `
					+ `coms_post(channel: "${env.channel}", on_behalf_of: "${env.msg_id}"), or ${env.sender_name} privately with coms_send.`,
				display: true,
				details: { msg_id: env.msg_id, channel: env.channel, sender: env.sender_name, sender_cwd: env.sender_cwd, hops: env.hops },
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
			hops: msg.hops,
			timestamp: nowIso(),
			response,
			error,
		};
		await sendEnvelope(msg.sender_endpoint, env);
	}

	/** Tells the sender this message will not be answered, then forgets it. */
	async function failInbound(msg: Inbound, error: string, self = identity!): Promise<void> {
		// Still part of this run's chain, so a send or post made afterwards continues its count
		chainedHops.set(msg.msg_id, msg.hops);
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
		if (typeof env.hops !== "number" || env.hops >= maxHops) {
			return answer(socket, { type: "nack", msg_id: env.msg_id, error: `hop limit reached (${env.hops} >= ${maxHops})` });
		}
		if (typeof env.prompt !== "string" || typeof env.sender_name !== "string") {
			return answer(socket, { type: "nack", msg_id: env.msg_id, error: "malformed prompt" });
		}
		if (inbound.has(env.msg_id)) return answer(socket, { type: "ack", msg_id: env.msg_id });
		const msg: Inbound = {
			msg_id: env.msg_id,
			hops: env.hops,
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
		log("inbound_prompt", { msg_id: env.msg_id, sender: env.sender_name, hops: env.hops });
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

	function handlePost(socket: net.Socket, env: PostEnvelope): void {
		const refuse = (error: string) => answer(socket, { type: "nack", msg_id: env.msg_id, error });
		if (!identity) return refuse("receiver has left coms");
		if (typeof env.hops !== "number" || env.hops >= maxPostHops) return refuse(`post hop limit reached (${env.hops} >= ${maxPostHops})`);
		if (typeof env.channel !== "string" || typeof env.message !== "string" || typeof env.sender_name !== "string") {
			return refuse("malformed post");
		}
		if (!identity.channels.includes(env.channel)) return refuse(`${identity.name} is not in #${env.channel}`);
		if (!deliverPost(env)) return refuse("receiver could not queue the post");
		answer(socket, { type: "ack", msg_id: env.msg_id });
		log("inbound_post", { msg_id: env.msg_id, channel: env.channel, sender: env.sender_name, hops: env.hops });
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
			else if (parsed.type === "post") handlePost(socket, parsed);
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
		for (const entry of registry.read(identity.project)) {
			if (entry.session_id === identity.session_id || entry.explicit || peerCards.has(entry.session_id) || seen.has(entry.name)) continue;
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
				hops: 0,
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
		const peers = registry.live(self.project).filter((e) => e.session_id !== self.session_id);
		const pings = await Promise.all(peers.map((p) => pingPeer(p)));
		// A leave or rejoin while pinging makes these results stale.
		if (identity !== self) return;
		const cards = pings.map((p) => p.card);
		// Read again rather than reuse `peers`: a peer that joined during the
		// pings may already have been sent a message.
		const liveSessions = new Set(registry.live(self.project).map((e) => e.session_id));
		failOrphanedOutbound(liveSessions);
		let changed = false;
		const seen = new Set<string>();
		peers.forEach((peer, i) => {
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
		// A peer whose registry entry is gone is dead. One that is still
		// registered but not answering is shown as stale for a while first.
		for (const [sid, card] of peerCards) {
			if (seen.has(sid)) continue;
			if (!liveSessions.has(sid) || ++card.staleCount > 6) peerCards.delete(sid);
			changed = true;
		}
		if (changed) installPoolWidget();
	}

	function writeRegistryEntry(): void {
		if (!identity) return;
		const entry: RegistryEntry = {
			session_id: identity.session_id,
			project: identity.project,
			name: identity.name,
			purpose: identity.purpose,
			model: modelId(),
			color: identity.color,
			pid: process.pid,
			endpoint: identity.endpoint,
			cwd: identity.cwd,
			started_at: identity.started_at,
			explicit: identity.explicit,
			version: 2,
			context_used_pct: contextUsedPct(),
			queue_depth: inbound.size,
			heartbeat_at: nowIso(),
			channels: identity.channels,
		};
		registry.write(entry, identity.project);
	}

	// ━━ Lifecycle ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

	const TOOL_NAMES = [
		"coms_list", "coms_send", "coms_reply", "coms_await",
		"coms_channels", "coms_channel_create", "coms_channel_join", "coms_channel_leave", "coms_post",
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
		const project = opts.project ?? identity?.project ?? "default";
		const purpose = opts.purpose ?? identity?.purpose ?? fm.description ?? "";
		const typedName = opts.name;
		if (!VALID_ID.test(project)) throw new Error(`project "${project}" may only use letters, numbers, - and _ (max 32)`);
		if (typedName !== undefined && !VALID_ID.test(typedName)) {
			throw new Error(`name "${typedName}" may only use letters, numbers, - and _ (max 32)`);
		}
		const desired = typedName ?? identity?.name ?? tidyName(fm.name) ?? `agent-${session_id.slice(-6).toLowerCase()}`;
		// A rename keeps the channels; channels never cross projects.
		const wanted = opts.channels ?? (identity?.project === project ? identity.channels : []);
		if (identity) await leave(`${identity.name} left coms before replying`);
		if (generation !== joinGeneration) throw new Superseded();

		const name = registry.uniqueName(project, desired);
		// A channel recorded in the session may have been removed since.
		const channels = [...new Set(wanted.filter((c) => typeof c === "string" && VALID_ID.test(c)).map((c) => c.toLowerCase()))]
			.filter((c) => registry.readChannel(project, c) !== null);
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
			project,
			explicit: pi.getFlag("coms-explicit") === true,
			cwd: ctx.cwd ?? process.cwd(),
			endpoint,
			started_at: nowIso(),
			channels,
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
		if (name !== desired) log("name_collision", { desired, assigned: name, project });
		log("join", { session_id, name, project });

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
		chainedHops.clear();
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
	// Records written before channels existed have no `channels`.
	type Membership = { session_id?: string } & (
		| ({ joined: true; channels?: string[] } & Required<Omit<JoinOptions, "channels">>)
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
			project: identity.project,
			purpose: identity.purpose,
			channels: [...identity.channels],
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
		let opts: JoinOptions | undefined;
		if (reason === "startup" && (pi.getFlag("coms") === true || flag("coms-name"))) {
			opts = { name: flag("coms-name"), project: flag("coms-project"), purpose: flag("coms-purpose") };
			// pi -c with flags: no flag sets channels, so the conversation's carry over within the same project
			const last = lastMembership(ctx);
			if (last?.joined && (opts.project ?? "default") === last.project) opts.channels = last.channels ?? [];
		} else {
			const last = lastMembership(ctx);
			if (last?.joined) opts = { name: last.name, project: last.project, purpose: last.purpose, channels: last.channels ?? [] };
		}
		if (!opts) return;
		try {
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
		} else if ((m.customType === "coms-reply" || m.customType === "coms-post") && typeof m.details?.hops === "number") {
			chainedHops.set(m.details.msg_id, m.details.hops);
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
		chainedHops.clear();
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
		description: "List the agents in your coms project, with their purpose, model and context usage.",
		promptSnippet: "List peer pi agents you can message with coms_send",
		parameters: {
			type: "object",
			properties: {
				include_explicit: { type: "boolean", description: "Include agents hidden with --coms-explicit." },
			},
		},
		async execute(_id: string, params: any) {
			const self = requireIdentity();
			const project = self.project;
			const entries = registry.live(project)
				.filter((e) => e.session_id !== self.session_id && (params.include_explicit || !e.explicit));
			const cards = (await Promise.all(entries.map((e) => pingPeer(e)))).map((p) => p.card);
			const agents = entries.map((e, i) => ({
				name: e.name,
				session_id: e.session_id,
				purpose: e.purpose,
				model: cards[i]?.model ?? e.model,
				cwd: e.cwd,
				alive: cards[i] != null,
				context_used_pct: cards[i]?.context_used_pct ?? null,
			}));
			const lines = agents.map((a) =>
				`${a.alive ? "●" : "✗"} ${a.name} (${a.model}) ${a.context_used_pct ?? "?"}% · ${a.cwd}${a.purpose ? ` — ${a.purpose}` : ""}`
			);
			return {
				content: text(agents.length === 0 ? "No peer agents found." : `${agents.length} peer(s):\n${lines.join("\n")}`),
				details: { agents, project },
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
			"When you call coms_send while handling a coms message, set on_behalf_of to that message's msg_id.",
		],
		parameters: {
			type: "object",
			properties: {
				target: { type: "string", description: "Peer name from coms_list." },
				message: { type: "string", description: "The message to send." },
				on_behalf_of: { type: "string", description: "msg_id of the coms message you are handling, if any." },
				response_schema: { type: "object", description: "Optional JSON Schema the reply must match." },
			},
			required: ["target", "message"],
		},
		async execute(_id: string, params: any) {
			const self = requireIdentity();
			const target = registry.resolve(params.target, self.project);
			if (!target) throw new Error(`no live agent named "${params.target}" in project ${self.project}; call coms_list to see peers`);
			if (target.session_id === self.session_id) throw new Error("cannot message yourself");
			const hops = chainHops(params.on_behalf_of);
			if (hops >= maxHops) throw new Error(`hop limit reached (${hops} >= ${maxHops}); stop relaying and report back instead`);

			const msg_id = ulid();
			let resolve!: (r: Result) => void;
			const out: Outbound = {
				msg_id,
				target_name: target.name,
				target_session: target.session_id,
				hops,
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
				hops,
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
			log("outbound_prompt", { msg_id, target: target.name, hops });
			return {
				content: text(`Sent to ${target.name} (msg_id ${msg_id}). The reply will arrive as a 'coms reply' message.`),
				details: { msg_id, target: target.name, target_session: target.session_id, hops },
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
			// Still part of this run's chain, so a send or post made after replying continues its count
			chainedHops.set(msg.msg_id, msg.hops);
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

	// ━━ Channels ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

	/** A valid channel name, lowercased: file names can't be trusted to tell Build from build (macOS can't). */
	function checkChannelName(name: unknown): string {
		const plain = typeof name === "string" ? name.replace(/^#/, "") : name;
		if (typeof plain !== "string" || !VALID_ID.test(plain)) {
			throw new Error(`channel name "${name}" may only use letters, numbers, - and _ (max 32)`);
		}
		return plain.toLowerCase();
	}

	/** Membership is part of the registry entry and the session record, so both are rewritten. */
	function setChannels(channels: string[]): void {
		const self = identity!;
		const previous = self.channels;
		self.channels = channels;
		try {
			writeRegistryEntry();
		} catch (err) {
			self.channels = previous;
			throw err;
		}
		recordJoined();
		updateStatus();
		installPoolWidget();
	}

	function createChannel(given: string, purpose = ""): ChannelInfo {
		const self = requireIdentity();
		const name = checkChannelName(given);
		const info: ChannelInfo = { name, purpose, created_by: self.name, created_at: nowIso() };
		if (!registry.createChannel(self.project, info)) {
			throw new Error(`#${name} already exists in project ${self.project}; join it with coms_channel_join`);
		}
		log("channel_created", { channel: name });
		joinChannel(name);
		return info;
	}

	/** Joins an existing channel; false if already a member. */
	function joinChannel(given: string): boolean {
		const self = requireIdentity();
		const name = checkChannelName(given);
		if (!registry.readChannel(self.project, name)) {
			throw new Error(`no channel #${name} in project ${self.project}; coms_channels lists them, coms_channel_create makes one`);
		}
		if (self.channels.includes(name)) return false;
		setChannels([...self.channels, name]);
		log("channel_joined", { channel: name });
		return true;
	}

	function leaveChannel(given: string): void {
		const self = requireIdentity();
		const name = checkChannelName(given);
		if (!self.channels.includes(name)) throw new Error(`you are not in #${name}`);
		setChannels(self.channels.filter((c) => c !== name));
		log("channel_left", { channel: name });
	}

	/** Channels in the project with their live members, read fresh. */
	function listChannels() {
		const self = requireIdentity();
		const entries = registry.live(self.project);
		return registry.listChannels(self.project).map((c) => ({
			...c,
			members: entries.filter((e) => e.channels?.includes(c.name)).map((e) => e.name).sort(),
			joined: self.channels.includes(c.name),
		}));
	}

	function formatChannels(channels: ReturnType<typeof listChannels>): string {
		if (channels.length === 0) return "No channels in this project. coms_channel_create makes one.";
		return channels.map((c) =>
			`${c.joined ? "●" : "○"} #${c.name}${c.purpose ? ` — ${c.purpose}` : ""} (created by ${c.created_by}) · `
				+ (c.members.length > 0 ? `members: ${c.members.join(", ")}` : "empty")
		).join("\n");
	}

	pi.registerTool({
		name: "coms_channels",
		defaultActive: false,
		label: "Coms Channels",
		description: "List the channels in your coms project with their purpose, creator and live members. ● marks the ones you are in.",
		promptSnippet: "List coms channels you can join or post to",
		parameters: { type: "object", properties: {} },
		async execute() {
			const channels = listChannels();
			return { content: text(formatChannels(channels)), details: { channels } };
		},
		...renderers?.coms_channels,
	});

	pi.registerTool({
		name: "coms_channel_create",
		defaultActive: false,
		label: "Coms Channel Create",
		description: "Create a named channel in your coms project and join it. Names use letters, numbers, - and _ (max 32).",
		promptSnippet: "Create a named coms channel and join it",
		parameters: {
			type: "object",
			properties: {
				name: { type: "string", description: "Channel name, e.g. build or review." },
				purpose: { type: "string", description: "What the channel is for, shown in coms_channels." },
			},
			required: ["name"],
		},
		async execute(_id: string, params: any) {
			const info = createChannel(params.name, params.purpose ?? "");
			return { content: text(`Created and joined #${info.name}.`), details: { channel: info.name } };
		},
		...renderers?.coms_channel,
	});

	pi.registerTool({
		name: "coms_channel_join",
		defaultActive: false,
		label: "Coms Channel Join",
		description: "Join an existing coms channel so you receive its posts and can post to it.",
		promptSnippet: "Join a coms channel",
		parameters: {
			type: "object",
			properties: { name: { type: "string", description: "Channel name from coms_channels." } },
			required: ["name"],
		},
		async execute(_id: string, params: any) {
			const joined = joinChannel(params.name);
			const name = checkChannelName(params.name);
			return { content: text(joined ? `Joined #${name}.` : `Already in #${name}.`), details: { channel: name } };
		},
		...renderers?.coms_channel,
	});

	pi.registerTool({
		name: "coms_channel_leave",
		defaultActive: false,
		label: "Coms Channel Leave",
		description: "Leave a coms channel. You stop receiving its posts.",
		parameters: {
			type: "object",
			properties: { name: { type: "string", description: "Channel name." } },
			required: ["name"],
		},
		async execute(_id: string, params: any) {
			leaveChannel(params.name);
			const name = checkChannelName(params.name);
			return { content: text(`Left #${name}.`), details: { channel: name } };
		},
		...renderers?.coms_channel,
	});

	pi.registerTool({
		name: "coms_post",
		defaultActive: false,
		label: "Coms Post",
		description:
			"Post a message to every other member of a coms channel you are in. "
			+ "Posts are broadcasts: no reply is expected and none comes back.",
		promptSnippet: "Broadcast a message to a coms channel",
		promptGuidelines: [
			"Don't answer every coms post. Use coms_post only when you have something the channel needs; a post needs no acknowledgement.",
			"When you post while handling a coms post or message, set on_behalf_of to its msg_id.",
		],
		parameters: {
			type: "object",
			properties: {
				channel: { type: "string", description: "Channel name, without #." },
				message: { type: "string", description: "The message to post." },
				on_behalf_of: { type: "string", description: "msg_id of the coms post or message you are handling, if any." },
			},
			required: ["channel", "message"],
		},
		async execute(_id: string, params: any) {
			const self = requireIdentity();
			const channel = checkChannelName(String(params.channel ?? ""));
			if (!self.channels.includes(channel)) {
				throw new Error(`you are not in #${channel}; join it with coms_channel_join first`);
			}
			const hops = chainHops(params.on_behalf_of);
			if (hops >= maxPostHops) {
				throw new Error(`post hop limit reached (${hops} >= ${maxPostHops}): posts made in answer to posts stop here so a channel can't set itself off; report back, or message one agent with coms_send`);
			}

			const msg_id = ulid();
			const env: PostEnvelope = {
				type: "post",
				msg_id,
				sender_session: self.session_id,
				sender_endpoint: self.endpoint,
				sender_name: self.name,
				sender_cwd: self.cwd,
				hops,
				timestamp: nowIso(),
				channel,
				message: params.message,
			};
			const members = registry.live(self.project)
				.filter((e) => e.session_id !== self.session_id && e.channels?.includes(channel));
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
			log("outbound_post", { msg_id, channel, hops, delivered: delivered.length, failed: failed.length });
			const missed = failed.length > 0 ? ` Not reached: ${failed.map((f) => `${f.name} (${f.error})`).join(", ")}.` : "";
			const summary = members.length === 0
				? `Posted to #${channel}, but no other members are in it.`
				: `Posted to #${channel}: ${delivered.length} of ${members.length} member(s) got it.${missed}`;
			return { content: text(summary), details: { msg_id, channel, hops, delivered, failed } };
		},
		...renderers?.coms_post,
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
		data.reply(identity ? { name: identity.name, project: identity.project, session_id: identity.session_id } : null);
	});

	/** pi-mini-coms:join {name?, project?, purpose?, done?(err|null)}: joins as /coms join would. */
	onEvent("pi-mini-coms:join", (data) => {
		if (disposed) return;
		const done = (err: Error | null) => {
			if (typeof data?.done !== "function") return;
			try { data.done(err); } catch { /* the caller's problem */ }
		};
		const opts: JoinOptions = {};
		for (const key of ["name", "project", "purpose"] as const) {
			if (typeof data?.[key] === "string") opts[key] = data[key];
		}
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
			if (t === "--project" || t === "--purpose") {
				const value = tokens[++i];
				if (value === undefined) throw new Error(`${t} needs a value`);
				opts[t === "--project" ? "project" : "purpose"] = value;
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

	/** /coms channel create|join|leave <name> [--purpose "…"] */
	function channelCommand(tokens: string[]): string {
		const [action, name, ...rest] = tokens;
		if (!["create", "join", "leave"].includes(action) || name === undefined || name.startsWith("--")) {
			throw new Error('usage: /coms channel create|join|leave <name> [--purpose "…"]');
		}
		let purpose: string | undefined;
		for (let i = 0; i < rest.length; i++) {
			if (rest[i] === "--purpose" && action === "create") {
				purpose = rest[++i];
				if (purpose === undefined) throw new Error("--purpose needs a value");
			} else {
				throw new Error(`unexpected "${rest[i]}"; quote a purpose with spaces`);
			}
		}
		const channel = name.replace(/^#/, "");
		if (action === "create") {
			createChannel(channel, purpose);
			return `📡 created and joined #${channel}`;
		}
		if (action === "join") return joinChannel(channel) ? `📡 joined #${channel}` : `📡 already in #${channel}`;
		leaveChannel(channel);
		return `📡 left #${channel}`;
	}

	function describe(): string {
		if (!identity) return "📡 coms is off in this session. Join with /coms join [name] [--project p] [--purpose \"…\"]";
		const channels = identity.channels.length > 0 ? `channels: ${channelTags(identity.channels)}` : "no channels";
		const waiting = [...outbound.values()].filter((o) => !o.result).map((o) => `→ waiting on ${o.target_name} (${o.msg_id})`);
		const unanswered = [...inbound.values()].map((m) => `← unanswered from ${m.sender_name} (${m.msg_id})`);
		return [`📡 ${identity.name}@${identity.project} · ${peerCards.size} peer(s) · ${channels}`, ...waiting, ...unanswered].join("\n");
	}

	/** Completes the subcommand, then a channel action, then a channel name. */
	function completeArgs(prefix: string): string[] {
		const words = prefix.trimStart().split(/\s+/);
		const last = words.at(-1) ?? "";
		const before = words.slice(0, -1).join(" ");
		const offer = (options: string[]) => options
			.filter((o) => o.startsWith(last) && o !== last)
			.map((o) => (before ? `${before} ${o}` : o));
		if (words.length === 1) return offer(["join", "leave", "channels", "channel"]);
		if (words[0] !== "channel") return [];
		if (words.length === 2) return offer(["create", "join", "leave"]);
		if (words.length !== 3 || !identity) return [];
		if (words[1] === "leave") return offer(identity.channels);
		if (words[1] === "join") {
			return offer(registry.listChannels(identity.project).map((c) => c.name).filter((c) => !identity!.channels.includes(c)));
		}
		return [];
	}

	pi.registerCommand("coms", {
		description: "Show coms status, or join/leave: /coms join [name] [--project p] [--purpose \"…\"] · /coms leave"
			+ " · /coms channels · /coms channel create|join|leave <name> [--purpose \"…\"]",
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
					say(ctx, `📡 joined coms as ${identity!.name}@${identity!.project}`, "info");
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
				} else if (sub === "channels") {
					say(ctx, formatChannels(listChannels()), "info");
				} else if (sub === "channel") {
					say(ctx, channelCommand(rest), "info");
				} else {
					say(ctx, `unknown subcommand "${sub}"; use /coms, /coms join, /coms leave, /coms channels or /coms channel`, "warning");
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
