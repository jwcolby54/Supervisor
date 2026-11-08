---
type: concept
title: Overview
description: What the MusicApp Supervisor is, why it exists, and how it keeps the always-on fleet alive.
resource: E:\DevPython\DataSourceQueue\Supervisor\supervisor.py
tags: [Supervisor]
---

# Overview

## What This Is

The MusicApp Supervisor is a standalone Windows-service host for the always-on
parts of the MyMusic runtime.

It owns:

- process supervision for queue workers and APIs
- process supervision for the always-on MyMusic hydrator workers
- process supervision for the artist Last.fm submit/collect workers
- process supervision for the song identity worker
- process supervision for the two local FastAPI apps
- process supervision for the Cloudflare tunnel
- dependency-gated startup
- dependency-gated runtime hold-down of downstream parts when an upstream
  service is unavailable
- bounded runtime health checks
- Vault auto-unseal
- maintenance-disable and reload control flags
- shared app-event/error logging into `crawler.app_event_log` while still
  keeping local rotating/per-part logs for operators

It does not own:

- MusicBrainz transport logic itself
- Last.fm transport logic itself
- MyMusic crawler business rules
- PostgreSQL schema ownership for the supervised projects

Those belong to MBQueue, FMQueue, MyMusic, and SharedPyLib respectively.

## Why It Exists

This project exists because the runtime has moved beyond "start a few scripts
by hand in terminals."

The fleet now includes:

- MBQueue API + worker
- FMQueue API + worker
- song hydrator submit/collect workers
- song Last.fm submit/collect workers
- artist hydrator submit/collect workers
- artist Last.fm submit/collect workers
- album hydrator submit/collect/hydrate workers
- song identity worker
- `music_explorer_pg`
- `graph_explorer_pg`
- `cloudflared_tunnel`

One owned supervisor is simpler and safer than re-creating those start/restart
rules in multiple launchers or asking the operator to remember them.

This is the current deployed shape, not just source intent. The live MyMusic
ops surface reports these parts under the running `MusicAppSupervisor` service.

## The Shape Of The System

At runtime the supervisor is one long-lived Python process plus a small set of
bounded helper scripts:

1. `supervisor.py` holds the part registry, dependency probes, startup gating,
 restart loop, maintenance/reload handling, and child process ownership.
2. Helper probes report health without giving the supervisor its own long-lived
 DB or Vault session.
3. `set_maintenance.py` manipulates local control flags that the supervisor
 consumes.
4. `verify_boot.py` gives the operator one post-boot health report.
5. Bootstrap/activation helpers provision the LocalSystem keyring and switch
 the service from the initial install state to the current keyring-backed
 state.
6. `supervisor_shared_logging.py` bridges Supervisor-side scripts into the
 shared `crawler.app_event_log` contract with emergency-file fallback.
7. `power_event_bridge.py` listens for Windows suspend/resume and drives the
 local maintenance flags so the fleet winds down before sleep and comes back in
 dependency order after resume.

The service identity is `LocalSystem`. Secrets are intended to live in
LocalSystem's keyring, not in the service registry config, after activation.

The Supervisor also owns two different helper classes of child process:

- bounded probes/diagnostics (`probe_worker_status.py`, queue runtime probes,
  `runtime_ops.py`)
- non-fleet companion processes such as `power_event_bridge.py`

## Runtime Dependency Rule

Dependency gating is not just a boot-time convenience.

If an upstream runtime dependency drops, the supervisor brings dependent parts
down and holds them down until the upstream dependency is healthy again.

Current important edges:

- `mbqueue_api` depends on `mbqueue_worker`
- `fmqueue_api` depends on `fmqueue_worker`
- MusicBrainz crawler lanes depend on `mbqueue_api`
- Last.fm crawler lanes depend on `fmqueue_api`
- `cloudflared_tunnel` depends on both local web apps
- `answer_desk_mcp` depends on the private Graph Explorer data origin
- public `graph_explorer_pg` depends on both `graph_data_origin` and
  `answer_desk_mcp`

This prevents a post-reboot or mid-run failure from turning into repeated local
connection-refused churn where a crawler worker keeps trying to use a queue API
that is not actually available yet.

## Current Parts Owned

The current fleet is declared in `supervisor.py` as `PARTS`.

Owned parts include:

- `mbqueue_worker`
- `mbqueue_api`
- `fmqueue_worker`
- `fmqueue_api`
- `song_hydrator_submit`
- `song_hydrator_collect`
- `song_lastfm_submit`
- `song_lastfm_collect`
- `artist_hydrator_submit`
- `artist_hydrator_collect`
- `artist_lastfm_submit`
- `artist_lastfm_collect`
- `album_hydrator_submit`
- `album_hydrator_collect`
- `album_hydrator_hydrate`
- `song_hydrator_identity_submit`
- `song_hydrator_identity_collect`
- `music_explorer_pg`
- `graph_data_origin` (private direct-read Graph Explorer origin on port 8003)
- `answer_desk_mcp` (shared MCP data boundary on port 8091)
- `answerdesk_stack_service` (the Answer Desk, port 8095; the graph app sends every question to it and has no second desk; `answer_desk_mcp` now carries only the graph data)
- `graph_explorer_pg`
- `cloudflared_tunnel`

The album hydrator lane is a full supervised member as of 2026-08-06 (the
three-stage MB-only album tracklist lane; see the MyMusic
`queue_async_hydration_model` and `music_explorer_pg` pages).

The live `/ops` surface reports the queue, hydrator, and web parts. Note the
`/ops` page's own `OPS_PARTS` list does not currently expose the artist Last.fm
submit/collect pair even though they are supervised parts here.

## Implementation Files

- `E:\DevPython\DataSourceQueue\Supervisor\supervisor.py`
- `E:\DevPython\DataSourceQueue\Supervisor\set_maintenance.py`
- `E:\DevPython\DataSourceQueue\Supervisor\probe_worker_status.py`
- `E:\DevPython\DataSourceQueue\Supervisor\read_supervisor_sysvars.py`
- `E:\DevPython\DataSourceQueue\Supervisor\verify_boot.py`
- `E:\DevPython\DataSourceQueue\Supervisor\unseal_vault.py`
- `E:\DevPython\DataSourceQueue\Supervisor\supervisor_shared_logging.py`
- `E:\DevPython\DataSourceQueue\Supervisor\install_service.py`
- `E:\DevPython\DataSourceQueue\Supervisor\elevated_activate.ps1`
- `E:\DevPython\DataSourceQueue\Supervisor\export_secrets.py`
- `E:\DevPython\DataSourceQueue\Supervisor\system_keyring_populate.py`
- `E:\DevPython\DataSourceQueue\Supervisor\system_keyring_selftest.py`

## Important Current Nuance

Do not use designflow/workflow documents as guidance for this repo. The
Supervisor wiki is the source of truth; code dive only to repair the wiki.

The repository still contains the initial installer flow in
`install_service.py`, which writes a bootstrap `VAULT_TOKEN` into the service
environment. The current intended deployed state is reached only after running
`elevated_activate.ps1`, which removes that plaintext token and leaves
`VAULT_ADDR` only.

So the durable mental model is:

- install
- populate LocalSystem keyring
- activate keyring-only runtime

not "raw install_service.py output forever."
