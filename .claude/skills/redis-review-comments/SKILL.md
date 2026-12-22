---
name: redis-review-comments
description: >
  Address review findings on an open fatal10110/js-redis-server PR: verify each one against real
  servers and the code, fix the confirmed ones with tests, rebut the wrong ones with evidence,
  reply on every thread. Followed by lanewright's implementation agents; also for a single PR
  ("address the review on PR 123"). Not for writing a review (use redis-review).
---

# Addressing review findings on a js-redis-server PR

1. Read the review file you were sent (in a lane) and the PR's unresolved review threads
   (`gh api graphql` reviewThreads of the PR; where GraphQL is refused, `gh api
   repos/fatal10110/js-redis-server/pulls/<n>/ccr/review_threads`).
2. Verify each item before touching code: re-probe the real servers (`probe.py run`), read the
   code it points at, and the server source when the item is about a version boundary. A finding
   is not right because a reviewer wrote it, and not wrong because it is inconvenient.
3. Confirmed and in scope: fix it with a test that fails without the fix. Confirmed but out of
   the lane's scope: file or amend an issue with the evidence, and say so in the reply. Wrong:
   reply with the counter-evidence (probe output per version, source lines, a test run).
4. Run the scoped gates for what you changed (the `redis-implement` skill, section 4), commit (never amend a
   pushed commit, never force-push), push.
5. Reply on every thread: "Fixed in <sha>: ..." or the rebuttal with evidence. Resolve the
   threads you fixed (`gh api graphql -f query='mutation { resolveReviewThread(input: {threadId:
   "<id>"}) { thread { isResolved } } }'`, or where GraphQL is refused `gh api -X POST
   repos/fatal10110/js-redis-server/pulls/<n>/ccr/comments/<comment id>/resolve`). Leave rebutted threads open for the reviewer.
