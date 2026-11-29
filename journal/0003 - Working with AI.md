# Working with AI
This entry is about *how* I built this project rather than *what* I built: where I used AI, where I
didn't, and the doubts I had along the way.

## Why use AI at all
When I started working on this, I set the goal of using AI as little as possible (if not at all).

I wanted to prove that I can still write good Rust code, especially after so long.

I realized later that not using AI would have been unrealistic. It's part of how I work day to day, 
and it's how I'd work on a real production project, so I wanted this project to show that workflow 
honestly rather than hide it.

The transcripts of every session with AI code are in `transcripts/`, so you can see
exactly what I asked for and what came back.

At the same time, I didn't want the result to be "AI wrote a payments engine". So I split the work
on purpose.

## What I did by hand
The first part of the project, before any AI session:
- Understanding the requirements, listing the open questions and deciding on them (journal 0001)
- The data model: `Tx`, `Account`, entries vs. disputes, `Decimal` instead of floats
- The first version of the processor, with the transaction rules
- The list of edge cases I wanted tested

That's where the domain lives, and it's the part I wanted to own fully: if I can't model the
problem myself, delegating the rest wouldn't mean much. It also had bugs (more on that below).

## What I delegated, and how
From then on, I worked the way I would at work: I set the goal and the design, the AI implemented
it, and I reviewed and steered. Roughly:
- **Mine:** the goals, the architecture and the decisions. Sharding by client (and why splitting
  by event type was wrong), the idle flush for slow streams, removing `DashMap`, how errors should
  behave, what the output should look like. Batching, parallel parsing and the 25/75 thread split
  were the AI's suggestions, which I agreed to after seeing the benchmarks.
- **The AI's:** most of the implementation after the first commit (the CSV source, CLI, tests,
  engine, parallel parsing, benchmark, telemetry, E2E script, docs), always against the guidelines 
  I gave it and with tests to check it.

My rule of thumb for "do it myself or delegate?":
- **Delegate** when I can state the goal precisely *and* verify the result independently (tests,
  property tests, benchmarks, an E2E against expected output).
- **Do it myself** when it's the core domain logic, when the decision is the hard part, or when I
  need to understand something deeply before I can judge someone else's version of it.

## Reviewing, not just accepting
The AI didn't get everything right, and neither did I. Some examples from the transcripts:
- **Where I pushed back or changed things by hand:** it sorted the output accounts, which isn't
  needed, so I removed it. I trimmed trailing zeros in the output. I asked for the tests to live in
  `processor.rs`, and limited fixes to exactly what I asked for.
- **Where I caught something:** I suspected that rounding `available + held` after adding could
  drift from the printed parts, and asked the AI to prove it. It could (`1.00004 + 1.00004`), so now
  `total` is the sum of the rounded parts. At the very end I also asked what happens when a
  `Decimal` overflows: it panicked and took the whole run down, so it's now a rejection.
- **Where the AI caught my mistakes:** the tests it wrote exposed two bugs in my hand-written
  processor (the overdraft check was under `Deposit`, and every dispute was rejected). I fixed both
  by hand. It also found a deadlock and a race in my original locking, and, in a final review, that
  input read errors were silently treated like malformed rows.

## My doubts
### "Am I showing my skills, or the AI's?"
This was the main one. 

I believe the skills that matter here are modelling the problem, making decisions, designing for 
correctness, and knowing whether the result is right. Typing every line isn't one of them.
That's why the first half is mine, and why the rest has tests I specified and transcripts showing 
the review.

I can explain and change every line in this repository.

### "Will it look like I asked the AI to do everything?"
Partly, it did do the heavy lifting, and I'm not going to pretend otherwise.

My belief is that every engineer I know who uses AI well works like this as well: you discuss goals 
and architecture, let the AI make the changes, and spend your time on judgment and review.

That's the part I wanted to show.

### "Did I over-engineer it?"
Very likely. A single-threaded loop would have been correct and fine.

I went further deliberately, to show how ordering and correctness survive parallelism, and measured
every step instead of guessing.

AI made that exploration cheap, which is exactly the kind of trade-off I'd want to discuss with 
other engineers before doing it in a real codebase.

### "Should I have written more by hand?"
Some of it, yes.

If I did it again, I'd run one end-to-end case through my processor before building anything on 
top of it: that would have caught my two bugs on day one instead of when the tests arrived.

Live and learn.

## What else I used AI for
Well, the boring stuff.

I used it to do a final check on the whole project to look for anything else that we might've
overlooked (as a formality, sometimes doing this does catch gaps; although they are rarely critical 
ones), and to write the docs.
