# pi-mini-coms

Peer-to-peer messaging between pi sessions on the same machine, one to one or to a whole group. Each session listens on a Unix socket and finds its peers through registry files in `~/.pi/coms/`.

Forked from `extensions/coms.ts` in [disler/pi-vs-claude-code](https://github.com/disler/pi-vs-claude-code) (MIT, see `LICENSE`). The transport, discovery and pool widget are largely unchanged. Replies work differently; see [Changes from coms.ts](#changes-from-comsts).

## Run

Sessions only join coms when you ask. Start them with `--coms-name` (or `--coms` for a generated name):

```bash
pi -e git:github.com/dcryan/pi-mini-coms --coms-name planner --coms-purpose "Plans the work"
pi -e git:github.com/dcryan/pi-mini-coms --coms-name coder   --coms-purpose "Writes the code"
```

Or install it once. Every session then has pi-mini-coms loaded but switched off: no socket, no registry entry, and the coms tools hidden from the model until it joins.

```bash
pi install git:github.com/dcryan/pi-mini-coms
```

A session that's already running can join from inside, after `/reload` if pi-mini-coms was installed after it started:

```text
/coms join planner --group biowai,biowai-build --purpose "Plans the work"
/coms leave
/coms
/coms groups
/coms group join biowai-review
/coms group leave biowai-review
```

`/coms join` takes only what you type. Without a name it uses `name` from the system prompt's frontmatter (tidied to a valid name, so `Code Reviewer` becomes `Code-Reviewer`), then `agent-xxxxxx`; groups default to `default`. Run it again while joined to change identity: anything you don't give keeps its current value, so `/coms join newname` is a rename. Names are unique on the machine, across groups; a name already in use gets a number appended (`carol2`).

Leaving or quitting ends the session's pending conversations, and so does anything that leaves and rejoins: a rename, `/reload`, and `/resume`. Messages it hasn't answered fail back to their senders, so they aren't left waiting. Replies it is still waiting on are lost, since they would arrive at the old socket, and the model isn't told.

Membership belongs to the conversation, recorded in the session file:

| | |
|---|---|
| `/reload` | stays joined, in the same groups |
| `/resume`, `pi -c`, `pi --session` | rejoins if the conversation was joined, with the same name (the one asked for, not a `carol2` suffix), purpose and groups |
| `/new` | starts out, like a fresh pi started without flags |
| `/fork`, `/clone`, `pi --fork` | starts out |
| after `/coms leave` | stays out when resumed |

The `--coms` flags only apply when pi starts. Given with `pi -c`, they win over the conversation's record; groups carry over unless `--coms-group` is given.

From a clone, use `pi -e ./pi-mini-coms`.

| Flag | Default |
|---|---|
| `--coms` | off. Join when pi starts. |
| `--coms-name` | Joins when pi starts, under this name: letters, numbers, `-` and `_`. Without it, `name` in the frontmatter of the `--system-prompt`/`--append-system-prompt` file (tidied), else `agent-xxxxxx`. A taken name gets a number appended. |
| `--coms-purpose` | frontmatter `description`. Purpose for the startup join, shown to peers in `coms_list` and the widget. |
| `--coms-group` | `default`. Groups for the startup join, comma-separated (`biowai,biowai-build`). `--coms-project` is the old name and still works. |
| `--coms-color` | frontmatter `color`, else a colour derived from the session id |
| `--coms-explicit` | off. Hides the agent from `coms_list` and the widget; peers can still message it by exact name. |

| Environment variable | Default |
|---|---|
| `PI_COMS_DIR` | `~/.pi/coms` |
| `PI_COMS_TIMEOUT_MS` | `1800000` (30 min), how long a sender waits for a reply |
| `PI_COMS_PING_INTERVAL_MS` | `10000` |

## Tools

| Tool | |
|---|---|
| `coms_list` | Agents you share a group with, with the shared groups, purpose, model, working directory and context usage |
| `coms_send` | Send a message. Returns a `msg_id` once the peer has queued it. Optional `response_schema`. |
| `coms_reply` | Answer a received message by `msg_id`. The only way a reply reaches the sender. |
| `coms_await` | Wait for the reply to a sent message |
| `coms_groups` | Groups with live members, and who is in each. `●` marks yours. |
| `coms_group_join` | Join a group, which creates it if nobody is in it yet |
| `coms_group_leave` | Leave a group. Your last one can't be left; use `/coms leave`. |
| `coms_broadcast` | Send to every other member of one of your groups. `group` can be left out when you're in only one. |

All of them are hidden from the model until the session joins coms.

## How a message travels

1. Alice calls `coms_send`. Bob's extension queues the message into his conversation as a follow-up, so it waits until his current work finishes, then starts a turn if he's idle.
2. Bob's model sees `📨 coms message from alice (msg_id …)` and answers with `coms_reply(msg_id, response)`.
3. If alice is blocked in `coms_await`, the reply is the tool's result. Otherwise it arrives in her conversation as `📬 coms reply from bob …` and starts a turn.

If Bob reads a message and ends his turn without answering, he is reminded once. If he ignores the reminder too, alice gets an error saying so. If Bob's run is aborted (Esc), the message stays unanswered and he's reminded at the end of his next run. Unanswered messages show in his status line. If Bob exits, alice gets an error for each message he hadn't answered.

## Groups

A group is just a name (letters, numbers, `-` and `_`, up to 32, stored in lowercase). An agent is in one or more groups and can message, and be messaged by, anyone it shares a group with. Agents that share no group can't see or reach each other. A group exists while anyone is in it, so joining one that's empty creates it. There are no group files: each agent lists its groups in its own registry entry.

Groups nest by convention, not by rule. For long-lived teams:

```text
biowai          lead-build, lead-audio, you
biowai-build    lead-build, builder-1, builder-2
biowai-audio    lead-audio, audio-1
```

The leads talk to each other in `biowai` and to their team in theirs; `builder-1` reaches `lead-build` but not `audio-1`.

Your groups are shown in the status line (`📡 lead-build · biowai, biowai-build`) and by `/coms`.

**How a broadcast travels.** Alice calls `coms_broadcast(group: "biowai-build", message)`. Her extension reads the registry and sends it to every other live member. Each one queues it as a follow-up, like a message, shown as `📢 biowai-build · alice: …`, with a note that no reply is required. There's no `msg_id` to answer, no reminder and no error back to alice if nobody reacts; a member who wants to respond messages alice or broadcasts. Alice's result says how many members got it and names any that couldn't be reached. Dead members are removed from the registry on the way, as `coms_send` does. An agent that has left the group refuses the broadcast.

There's no hop or loop limit. The models are told a broadcast needs no acknowledgement, and they don't answer each other forever in practice.

## Discovery and cleanup

An agent registers when it joins by opening `sockets/<session-id>.sock` and writing `agents/<name>.json` with its groups, PID, socket and heartbeat time. It rewrites the file every 30 seconds. There's no central list: `coms_list` and `coms_send` read the folder on each call, and every agent re-reads it and pings its peers every 10 seconds for the widget.

On a clean exit an agent deletes its own file and socket. After a crash, the other agents clean up. A peer is treated as dead, and its file and socket are deleted, when:

- its PID no longer exists
- nothing is listening on its socket (for example, its PID was reused by another process)
- it doesn't answer a ping and its heartbeat is more than 90 seconds old (hung). A stale heartbeat alone doesn't count, since a sleeping laptop pauses every agent's heartbeat.

Messages still waiting on a peer that has disappeared fail with `<name> is no longer running` at the next ping cycle, so senders don't wait out the 30-minute timeout.

## Changes from coms.ts

- **Explicit replies.** The original sent the agent's last assistant text to the most recent unanswered message whenever any run ended. A turn the user started could be sent to a peer, and of two messages arriving together only the newer got an answer. Now only `coms_reply` sends a reply, and each message is answered by id.
- **Failed or aborted runs** no longer send anything. Unanswered messages get a reminder, then an error to the sender (see above).
- **Replies are delivered** into the sender's conversation when it isn't waiting in `coms_await`. Previously they were only visible by polling with `coms_get`, which has been removed.
- **8 MiB message cap**, measured in bytes. Was 64 KB, measured in characters.
- `coms_await` can be aborted with Esc.
- **Opt-in.** Loading the extension no longer joins coms; `--coms`, `--coms-name` or `/coms join` does, and `/coms leave` exits. The tools are hidden from the model while a session is out.
- **Groups** replace the original's single namespace: an agent is in one or more, and only sees and reaches agents it shares one with. No hop limit.
- Flags are prefixed `--coms-` so they don't collide with other extensions.
- No dependency on the demo repo's `themeMap.ts`. Tool schemas are plain JSON Schema.
- Crashed agents' sockets are deleted, unreachable or hung agents are removed, and messages waiting on a vanished peer fail at the next ping cycle (see above).
- **Broadcasts** to a group (see [Groups](#groups)). The original only had direct messages.
- The extension never touches pi or its context after the session shuts down, so a late reply, broadcast or timer can't crash pi.
- Other extensions can ask who the session is and make it join (see [For other extensions](#for-other-extensions)).
- `coms-net` (the networked version) is not included.

## For other extensions

pi-mini-coms listens on `pi.events`, the bus shared by every extension in a pi process. Both listeners are removed when the session shuts down.

`pi-mini-coms:identity` asks who this session is. `reply` is called synchronously, before `emit` returns:

```ts
let me: { name: string; groups: string[]; session_id: string } | null = null;
pi.events.emit("pi-mini-coms:identity", { reply: (info) => { me = info; } });
// me is null when the session hasn't joined coms
```

`pi-mini-coms:join` joins as `/coms join` would. Fields left out work the same way, so a joined session keeps its current name, groups and purpose. `done` is called afterwards with `null` or the error:

```ts
pi.events.emit("pi-mini-coms:join", {
	name: "worker", groups: ["biowai", "biowai-build"], purpose: "Runs tasks",
	done: (err) => { if (err) console.error(err.message); },
});
```

If pi-mini-coms isn't loaded nobody answers, so `reply` and `done` are never called.

## Limits

- Messages and broadcasts aren't persisted, only membership. If either side restarts, messages still waiting for a reply are lost.
- Any process running as your user can send a prompt to an agent. The coms directory is `0700`, so other users can't.
- `response_schema` is shown to the receiver, and the reply must parse as JSON. It isn't validated against the schema.
- Same machine only.

## Tests

```bash
npm test             # unit tests: two in-process agents over real sockets, no model calls
npm run e2e          # two real pi processes in RPC mode; a few cheap model calls
node scripts/e2e.ts openai/gpt-5.4-mini   # pick another provider/model
```
