# Epics, sub-areas and work items

How we structure a body of work that is too large for one pull request, so that
it stays navigable while it is in progress and still reads as a record once it
is done.

This describes GitHub's native **sub-issues**, which nest issues into a tree,
and the **Development link**, which attaches a pull request to the issue it
closes. Both are repository features rather than conventions, so the tree is
rendered and counted by GitHub rather than maintained by hand.

## The shape

Three levels. Nothing deeper, and nothing shallower for work that spans more
than a handful of pull requests.

```
Epic                        why this body of work exists, and when it is done
  Sub-area                  one coherent part of it, owned end to end
      Work item             one unit a single pull request can close
          └ pull request    attached by Development link, closes the item
```

A real instance, from the planner work:

```
#3884  Improved planner (v2)
  #4205  Planner engine foundations
      #3898  Add union find                  ← closed by PR #3232
```

The levels are not arbitrary. Each answers a different question, and a reader
arriving at any one of them should not have to climb to understand it.

### Epic

Why the work exists and how you will know it is finished. An epic is a
commitment to an outcome, not a container for tickets.

It should carry:

- **The motivation**, with whatever measurement prompted it. A number that was
  measured against a specific revision is worth more than an adjective, and it
  lets the next reader re-check it.
- **Acceptance criteria for the epic itself.** Usually about completeness and
  about what must not regress, rather than about any individual change.
- **What is deliberately out of scope**, and why. This is the part most often
  skipped and the part that pays. An excluded option that is written down with
  its reason stops the same proposal arriving again in six months, and stops a
  reviewer wondering whether it was considered.

An epic should not list its children in prose. The sub-issue panel does that,
stays correct, and counts itself.

### Sub-area

One coherent part of the epic, which a single person or pair can hold in their
head. It is the level at which work is picked up and put down.

It should carry its own motivation and its own acceptance criteria, because
whoever picks it up should not need the epic to start. Where the epic's
motivation is "the codebase has grown and duplication is costing us", a
sub-area's is "these six index families are the same code six times, and three
of the copies have already drifted".

Acceptance criteria at this level are about the invariant the whole sub-area
must preserve: *no test removed, renamed or disabled*, or *no behaviour change
unless an item says otherwise and says why*. Individual items inherit them.

### Work item

One unit of work a single pull request can close. This is the leaf, and it is
where a pull request attaches.

It should carry:

- **Motivation**: what is wrong, specifically, with the measurement if there is
  one.
- **Acceptance criteria**: a checklist of what must be true for this to be
  done. Write these so someone else could verify them without asking you.
- **Open questions**, where a decision was made that a reviewer might
  reasonably take the other way. Putting these in the issue rather than leaving
  them implicit in the diff is how they get decided rather than merged past.

A work item exists even when the pull request is already merged. The tree is a
record as much as a plan, and an epic that only lists its unfinished parts
cannot be read afterwards.

## Linking

### Sub-issues: parent to child

```bash
CHILD_ID=$(gh api repos/memgraph/memgraph/issues/<child> --jq '.id')
gh api -X POST repos/memgraph/memgraph/issues/<parent>/sub_issues \
  -F sub_issue_id="$CHILD_ID"
```

Note it takes the child's **`id`**, the large internal number, not its issue
number. Fetch it rather than guessing.

**A pull request cannot be a sub-issue.** The API rejects it:

```
422  Sub issue may only be an issue
```

This is the single most useful thing to know before planning a tree. It is why
every pull request needs a work item to hang from, and why the leaf level
exists at all. Do not try to shortcut it by listing pull requests in the
parent's body: that produces a cross-reference, not a tracked child, and it
will not count or close.

Read a tree back with:

```bash
gh api repos/memgraph/memgraph/issues/<n>/sub_issues --jq '.[] | "#\(.number) \(.title)"'
gh api repos/memgraph/memgraph/issues/<n> --jq '.sub_issues_summary'
```

### Development link: pull request to work item

This is what closes the issue when the pull request merges, and what fills the
Development panel. There are two routes.

**Before the branch exists**, which is the clean one:

```bash
gh issue develop <issue> --repo memgraph/memgraph --name <branch> --base master
git push origin <local>:<branch>
gh pr create --draft --head <branch> ...
```

`gh issue develop` creates the branch already linked. No keyword, no second
step. The ordering matters: it *creates* a branch, so given a name that already
exists it silently creates nothing and `gh` then fails on an empty ref. There
is no adopt-an-existing-branch operation.

**After the pull request exists**, which is the recovery:

```bash
ISSUE_ID=$(gh api graphql -f query='{ repository(owner:"memgraph", name:"memgraph") {
  issue(number: <issue>) { id } } }' --jq '.data.repository.issue.id')
PR_ID=$(gh api graphql -f query='{ repository(owner:"memgraph", name:"memgraph") {
  pullRequest(number: <pr>) { id } } }' --jq '.data.repository.pullRequest.id')
gh api graphql -f query="mutation { addCloseIssueReferences(input:
  {issueId: \"$ISSUE_ID\", pullRequestIds: [\"$PR_ID\"]}) { clientMutationId } }"
```

It takes a list, so one work item can be closed by several pull requests. That
is the right shape when a unit of work was split for reviewability: helpers
first, then the change they enable.

The mutation reports success whether or not it changed anything, so verify from
the pull request side and check the number that comes back:

```bash
gh api graphql -f query='{ repository(owner:"memgraph", name:"memgraph") {
  pullRequest(number: <pr>) { closingIssuesReferences(first:5) { nodes { number } } } } }'
```

Linking ten pull requests by hand is exactly the situation where two get
swapped.

### What does not create a Development link

- **A comment** mentioning `#123`. That is a timeline cross-reference. It is
  visible, it closes nothing, and it does not appear in the Development panel.
- **A mention in an issue body.** Same.
- **A closing keyword in the pull request description.** This does work, but
  this repository squashes using the description, so the keyword would land in
  the commit message, and our commit conventions forbid issue references there.
  Use it only where the description is not the commit message.

Deleting a closing keyword later removes the link with it.

## Building a new epic

1. **Write the epic body first**, including the out-of-scope section. If you
   cannot say what is excluded, the epic is not yet understood well enough to
   split.
2. **Decide the sub-areas** by what a person would own, not by what is
   convenient to list. Between four and eight is usual. If a sub-area has one
   child it is probably a work item wearing the wrong hat.
3. **Create the sub-areas, attach them**, then create the work items and attach
   those. Create parents before children so the attach is one pass.
4. **Attach pull requests to work items**, not to sub-areas. A sub-area is not
   finished when one pull request merges, so a Development link there would
   close it early.
5. **Close by hand any work item whose pull request merged before the link
   existed.** The link does not apply retroactively. Say which pull request
   delivered it in the closing comment.

## Cleaning up an existing epic

Most untidy epics have the same three faults.

**Children listed in prose.** Convert each bullet to a real sub-issue, then
delete the prose. Two lists of the same thing disagree the moment one is
edited, and the handwritten one is always the stale one.

**Pull requests referenced but not linked.** Check for the Development link
rather than trusting the timeline:

```bash
gh api graphql -f query='{ repository(owner:"memgraph", name:"memgraph") {
  pullRequest(number: <pr>) { closingIssuesReferences(first:5) { nodes { number } } } } }'
```

An empty `nodes` array means no link, whatever the conversation shows.

**Work items with no acceptance criteria.** These are the ones that get
reopened after merge because nobody agreed what done meant. Write the criteria
even retroactively; it costs minutes and it is what makes the tree readable as
a record.

A sweep script that prints the whole tree with each leaf's state and linked
pull request is worth keeping around; it makes all three faults visible at
once.

## Conventions that are not enforced by the API

- **Labels.** Put the area and kind labels on the sub-area and the work items.
  The epic gets `epic`.
- **Milestones.** Work items take a milestone. An epic usually should not: its
  span is longer than a release, and a milestone on it will be wrong within a
  month.
- **Titles.** A work item's title should say what will be true when it is done,
  in the imperative: *Delete the unreachable Grappolo variants*, not *Grappolo
  cleanup*. The title is what people read in the tree, and a noun phrase makes
  them open the issue to find out what it means.
- **One fact, one place.** If a measurement belongs to a sub-area, state it
  there and let the work items refer to it. Repeating it in five children
  guarantees four of them go stale.
