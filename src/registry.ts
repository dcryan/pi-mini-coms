// Peer discovery: one JSON file per live agent under <comsDir>/agents/<name>.json.
// Names are unique on the machine. Each entry lists the groups the agent is
// in; a group exists while anyone is in it, so there are no group files.

import * as fs from "node:fs";
import * as path from "node:path";

export interface RegistryEntry {
	session_id: string;
	name: string;
	purpose: string;
	model: string;
	color: string;
	pid: number;
	endpoint: string;
	cwd: string;
	started_at: string;
	explicit: boolean;
	version: number;
	/** Groups this agent is in. It can message, and be messaged by, anyone it shares one with. */
	groups: string[];
	context_used_pct?: number;
	queue_depth?: number;
	heartbeat_at?: string;
}

/** True when the two agents share a group. */
export function sharesGroup(a: { groups?: string[] }, b: { groups?: string[] }): boolean {
	return (a.groups ?? []).some((g) => (b.groups ?? []).includes(g));
}

export function createRegistry(comsDir: string) {
	const agentsDir = path.join(comsDir, "agents");
	const socketsDir = path.join(comsDir, "sockets");
	const entryPath = (name: string) => path.join(agentsDir, `${name}.json`);

	function write(entry: RegistryEntry): string {
		fs.mkdirSync(agentsDir, { recursive: true });
		const final = entryPath(entry.name);
		const tmp = `${final}.${process.pid}.tmp`;
		fs.writeFileSync(tmp, JSON.stringify(entry, null, 2));
		fs.renameSync(tmp, final);
		return final;
	}

	/**
	 * Deletes an agent's registry file and socket. The file is only deleted if
	 * it still belongs to the same session, so a newer agent that took the name
	 * keeps its entry.
	 */
	function remove(entry: Pick<RegistryEntry, "session_id" | "name" | "endpoint">): void {
		const file = entryPath(entry.name);
		try {
			if (JSON.parse(fs.readFileSync(file, "utf-8")).session_id === entry.session_id) fs.unlinkSync(file);
		} catch { /* already gone or unreadable */ }
		if (process.platform !== "win32" && path.dirname(entry.endpoint) === socketsDir) {
			try { fs.unlinkSync(entry.endpoint); } catch { /* already gone */ }
		}
	}

	function read(): RegistryEntry[] {
		let files: string[];
		try {
			files = fs.readdirSync(agentsDir);
		} catch {
			return [];
		}
		const out: RegistryEntry[] = [];
		for (const f of files) {
			if (!f.endsWith(".json")) continue;
			try {
				const parsed = JSON.parse(fs.readFileSync(path.join(agentsDir, f), "utf-8"));
				if (parsed && typeof parsed.session_id === "string") {
					out.push({ ...parsed, groups: Array.isArray(parsed.groups) ? parsed.groups : [] });
				}
			} catch {
				// skip malformed or half-written entries
			}
		}
		return out;
	}

	/**
	 * Reads every entry and deletes those whose process has exited. Agents
	 * whose process is alive but not listening are found by pinging.
	 */
	function live(): RegistryEntry[] {
		const out: RegistryEntry[] = [];
		for (const entry of read()) {
			try {
				process.kill(entry.pid, 0);
				out.push(entry);
			} catch (e: any) {
				// EPERM means the process exists but belongs to someone else.
				if (e?.code === "ESRCH") remove(entry);
				else out.push(entry);
			}
		}
		return out;
	}

	/** `desired`, or `desired2`, `desired3`… shortened to stay within 32 characters. */
	function uniqueName(desired: string): string {
		// Lowercased: a case-insensitive file system keeps Bob and bob in one file
		const taken = new Set(live().map((e) => e.name.toLowerCase()));
		if (!taken.has(desired.toLowerCase())) return desired;
		const candidate = (n: number) => desired.slice(0, 32 - String(n).length) + n;
		let n = 2;
		while (taken.has(candidate(n).toLowerCase())) n++;
		return candidate(n);
	}

	/** An agent by name or session id. */
	function resolve(target: string): RegistryEntry | null {
		return live().find((e) => e.name === target || e.session_id === target) ?? null;
	}

	return { write, remove, read, live, uniqueName, resolve };
}

export type Registry = ReturnType<typeof createRegistry>;
