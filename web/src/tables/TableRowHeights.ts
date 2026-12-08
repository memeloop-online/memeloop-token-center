/** Prefix heights for native table rows: rebuild on order changes, update measurements locally. */
export class TableRowHeights {
  private readonly heights: Float64Array;
  private readonly sums: Float64Array;

  constructor(keys: readonly string[], known: ReadonlyMap<string, number>) {
    this.heights = new Float64Array(keys.length);
    this.sums = new Float64Array(keys.length + 1);
    // Unmeasured rows use scroll geometry only; every row remains reachable.
    for (let index = 0; index < keys.length; index++) {
      const height = known.get(keys[index]) ?? 80;
      this.heights[index] = height;
      const node = index + 1;
      this.sums[node] += height;
      const parent = node + (node & -node);
      if (parent < this.sums.length) this.sums[parent] += this.sums[node];
    }
  }

  height(index: number): number { return this.heights[index]; }

  offset(end: number): number {
    let sum = 0;
    for (let node = end; node > 0; node -= node & -node) sum += this.sums[node];
    return sum;
  }

  measure(index: number, height: number): boolean {
    const delta = height - this.heights[index];
    if (Math.abs(delta) <= 0.5) return false;
    this.heights[index] = height;
    for (let node = index + 1; node < this.sums.length; node += node & -node) this.sums[node] += delta;
    return true;
  }

  indexAt(offset: number): number {
    let index = 0;
    let prefix = 0;
    let step = 1;
    while (step * 2 <= this.heights.length) step *= 2;
    for (; step > 0; step = Math.floor(step / 2)) {
      const next = index + step;
      if (next < this.sums.length && prefix + this.sums[next] <= offset) {
        index = next;
        prefix += this.sums[next];
      }
    }
    return Math.min(index, Math.max(0, this.heights.length - 1));
  }
}
