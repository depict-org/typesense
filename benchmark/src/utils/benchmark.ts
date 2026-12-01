import type { FormattedSearchResult } from "@/commands/benchmark";

export function exceedsSearchBenchmarkThreshold(
  row: Pick<FormattedSearchResult, "oldValue" | "newValue" | "percentageChange">,
  threshold: { percentage: number; milliseconds: number },
): boolean {
  const oldMilliseconds = Number.parseFloat(row.oldValue);
  const newMilliseconds = Number.parseFloat(row.newValue);

  return row.percentageChange > threshold.percentage && newMilliseconds > oldMilliseconds + threshold.milliseconds;
}
