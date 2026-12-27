export const BUCKETS = ['0-5', '6-10', '11+'];
export const bucketOf = r => BUCKETS[r <= 5 ? 0 : r <= 10 ? 1 : 2];
// 10 for the right bucket, 3 for the neighbouring one
export const points = (pick, real) => [10, 3, 0][Math.abs(BUCKETS.indexOf(pick) - BUCKETS.indexOf(real))];
// AI text may only use numbers that exist in the data it was given
export const grounded = (text, data) => {
  const ok = new Set(JSON.stringify(data).match(/\d+(\.\d+)?/g));
  return (text.match(/\d+(\.\d+)?/g) || []).every(n => ok.has(n));
};
