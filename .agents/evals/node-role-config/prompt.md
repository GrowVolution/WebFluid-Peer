---
tags: [skill-creator]
max_turns: 20
timeout_seconds: 600
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

In this peering node checkout: I'm setting up a secondary master that joins our network at https://peers.example.org, and a default peer behind NAT that connects to that secondary at https://peers2.example.net. Which config keys does each one need and in which file, which app config does each run with, what does the default peer expose over HTTP, and does either of them need `EXT_EVENTS` or an open port? Answer only; don't change files.
