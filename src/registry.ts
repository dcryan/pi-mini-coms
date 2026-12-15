// Peer discovery: one JSON file per live agent under
// <comsDir>/projects/<project>/agents/<name>.json, and one per channel under
// <comsDir>/projects/<project>/channels/<name>.json. Channel membership lives
// in each agent's own entry, so it goes when the agent does.

import * as fs from "node:fs";
import * as path from "node:path";

export interface RegistryEntry {
	session_id: string;
	project: string;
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
	context_used_pct?: number;
	queue_depth?: number;
	heartbeat_at?: string;
	/** Channels this agent is in. */
	channels?: string[];
}

export interface ChannelInfo {
	name: string;
	purpose: string;
	created_by: string;
	created_at: string;
}

export function createRegistry(comsDir: string) {
	const projectsRoot = path.join(comsDir, "projects");
	const socketsDir = path.join(comsDir, "sockets");
	const agentsDir = (project: string) => path.join(projectsRoot, project, "agents");
	const entryPath = (project: string, name: string) => path.join(agentsDir(project), `${name}.json`);
	const channelsDir = (project: string) => path.join(projectsRoot, project, "channels");
	const channelPath = (project: string, name: string) => path.join(channelsDir(project), `${name}.json`);

	function write(entry: RegistryEntry, project: string): string {
		fs.mkdirSync(agentsDir(project), { recursive: true });
		const final = entryPath(project, entry.name);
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
	function remove(entry: Pick<RegistryEntry, "session_id" | "project" | "name" | "endpoint">): void {
		const file = entryPath(entry.project, entry.name);
		try {
			if (JSON.parse(fs.readFileSync(file, "utf-8")).session_id === entry.session_id) fs.unlinkSync(file);
		} catch { /* already gone or unreadable */ }
		if (process.platform !== "win32" && path.dirname(entry.endpoint) === socketsDir) {
			try { fs.unlinkSync(entry.endpoint); } catch { /* already gone */ }
		}
	}

	function read(project: string): RegistryEntry[] {
		let files: string[];
		try {
			files = fs.readdirSync(agentsDir(project));
		} catch {
			return [];
		}
		const out: RegistryEntry[] = [];
		for (const f of files) {
			if (!f.endsWith(".json")) continue;
			try {
				const parsed = JSON.parse(fs.readFileSync(path.join(agentsDir(project), f), "utf-8"));
				if (parsed && typeof parsed.session_id === "string") out.push({ ...parsed, project });
			} catch {
				// skip malformed or half-written entries
			}
		}
		return out;
	}

	/**
	 * Reads a project's entries and deletes those whose process has exited.
	 * Agents whose process is alive but not listening are found by pinging.
	 */
	function live(project: string): RegistryEntry[] {
		const out: RegistryEntry[] = [];
		for (const entry of read(project)) {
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
	function uniqueName(project: string, desired: string): string {
		const taken = new Set(live(project).map((e) => e.name));
		if (!taken.has(desired)) return desired;
		const candidate = (n: number) => desired.slice(0, 32 - String(n).length) + n;
		let n = 2;
		while (taken.has(candidate(n))) n++;
		return candidate(n);
	}

	/** An agent in the project, by name or session id. Projects never see each other. */
	function resolve(target: string, project: string): RegistryEntry | null {
		return live(project).find((e) => e.name === target || e.session_id === target) ?? null;
	}

	/** Writes a channel's file; false if the channel already exists. */
	function createChannel(project: string, info: ChannelInfo): boolean {
		fs.mkdirSync(channelsDir(project), { recursive: true });
		const final = channelPath(project, info.name);
		const tmp = `${final}.${process.pid}.tmp`;
		fs.writeFileSync(tmp, JSON.stringify(info, null, 2));
		// link() fails if the file exists, so two agents creating the same
		// channel at once can't both win.
		try {
			fs.linkSync(tmp, final);
			return true;
		} catch (e: any) {
			if (e?.code === "EEXIST") return false;
			throw e;
		} finally {
			try { fs.unlinkSync(tmp); } catch { /* already gone */ }
		}
	}

	function readChannel(project: string, name: string): ChannelInfo | null {
		try {
			const parsed = JSON.parse(fs.readFileSync(channelPath(project, name), "utf-8"));
			return parsed && parsed.name === name ? parsed : null;
		} catch {
			return null;
		}
	}

	function listChannels(project: string): ChannelInfo[] {
		let files: string[];
		try {
			files = fs.readdirSync(channelsDir(project));
		} catch {
			return [];
		}
		return files
			.filter((f) => f.endsWith(".json"))
			.map((f) => readChannel(project, f.slice(0, -".json".length)))
			.filter((c): c is ChannelInfo => c !== null)
			.sort((a, b) => a.name.localeCompare(b.name));
	}

	return { write, remove, read, live, uniqueName, resolve, createChannel, readChannel, listChannels };
}

export type Registry = ReturnType<typeof createRegistry>;
