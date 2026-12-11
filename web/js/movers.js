// Which stocks moved up or down the list by themselves.
//
// When one stock jumps from 5th to 2nd, the ones it passed slide down a place
// each, but they didn't move: only the jumper gets an arrow (the user's rule:
// "only the aggressor"). The stocks that kept their order relative to each
// other are the largest set whose old order survives (a longest increasing
// subsequence of their old positions); everyone else moved. When two choices
// are equally large (two stocks just swapped), the one whose change from close
// moved less is taken as the one that stayed put.

/**
 * @param {string[]} before  symbols, best rank first, at the last update
 * @param {Map<string, number>} beforeChange  each one's change from close then
 * @param {string[]} after  symbols, best rank first, now
 * @param {Map<string, number>} afterChange  each one's change from close now
 * @returns {Map<string, "up"|"down">}  only the stocks that moved themselves
 */
export function aggressors(before, beforeChange, after, afterChange) {
  const was = new Map(before.map((s, i) => [s, i]));
  const both = after.filter((s) => was.has(s));
  const n = both.length;
  const out = new Map();
  if (n < 2) return out;
  const oldPos = both.map((s) => was.get(s));
  // Each stock that stays counts 1, plus a sliver more the less its change moved,
  // so the count decides first and the smaller mover stays on a tie.
  const weight = both.map((s) => {
    const d = Math.abs((afterChange.get(s) ?? 0) - (beforeChange.get(s) ?? 0));
    return 1 + 1e-3 / (1 + (Number.isFinite(d) ? d : 0));
  });
  const best = new Array(n).fill(0);
  const prev = new Array(n).fill(-1);
  let top = -1;
  for (let i = 0; i < n; i++) {
    best[i] = weight[i];
    for (let j = 0; j < i; j++) {
      if (oldPos[j] < oldPos[i] && best[j] + weight[i] > best[i]) {
        best[i] = best[j] + weight[i];
        prev[i] = j;
      }
    }
    if (top < 0 || best[i] > best[top]) top = i;
  }
  const stayed = new Set();
  for (let i = top; i >= 0; i = prev[i]) stayed.add(i);
  // Directions are by place among the stocks on both lists, so ones joining
  // or leaving the list don't count as anyone moving.
  const oldRank = new Map([...both].sort((a, b) => was.get(a) - was.get(b)).map((s, i) => [s, i]));
  both.forEach((s, i) => {
    if (stayed.has(i)) return;
    const from = oldRank.get(s);
    if (i < from) out.set(s, "up");
    else if (i > from) out.set(s, "down");
  });
  return out;
}
