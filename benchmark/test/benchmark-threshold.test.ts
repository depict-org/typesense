import { expect, it } from "vitest";

import { exceedsSearchBenchmarkThreshold } from "../src/utils/benchmark";

it("applies the millisecond floor before failing a search benchmark regression", () => {
  const threshold = { percentage: 50, milliseconds: 5 };

  expect(
    exceedsSearchBenchmarkThreshold({ oldValue: "1ms", newValue: "2ms", percentageChange: 100 }, threshold),
  ).toBe(false);
  expect(
    exceedsSearchBenchmarkThreshold({ oldValue: "1ms", newValue: "9ms", percentageChange: 800 }, threshold),
  ).toBe(true);
});
