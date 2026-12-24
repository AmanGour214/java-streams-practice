# Java Streams practice

An interactive page for practising the Java Stream API: 79 questions in 12 topics
(filter/map to collectors, grouping, flatMap, Optional, interview classics and gotchas),
each with expected output, a hint and a reference solution.

**Open it:** https://amangour214.github.io/java-streams-practice/

**Kafka notes:** https://amangour214.github.io/java-streams-practice/kafka/, my Kafka interview notes with flashcards and small demos.
To update them, edit `kafka/kafka-notes.md` and run `python3 kafka/build-html.py`.

## What it does

- Write your solution under each question; code, notes and status save as you type.
- **▶ Run** compiles and runs your code with real Java and checks the output against the expected output.
- **Journal** lists everything you've worked on, with your code, output and notes.
- **Sync** keeps your progress in a secret GitHub Gist, so the same journal shows up on every device.
- Export/import a JSON backup, or export the journal as Markdown.

## Running code

GitHub Pages can only serve files, so code runs on your own computer through `Runner.java`
(Java 16+):

```
git clone https://github.com/AmanGour214/java-streams-practice.git
cd java-streams-practice
java Runner.java
```

Leave it running. Both http://localhost:8765 and the hosted page can then run code. On the
hosted page the browser may ask once for permission to reach your local network; allow it.

The runner listens on 127.0.0.1 only and accepts code only from those two pages. Each run gets
a fresh temp folder, 256 MB of memory and a 10-second time limit.

## Sync

Click **Sync** on the page and paste a GitHub token that has only the `gist` scope
([create one](https://github.com/settings/tokens/new?scopes=gist&description=Java%20Streams%20practice)).
The token is stored only in that browser. Your answers go to a secret gist, not to this repository.
