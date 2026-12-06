import { render } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { EmptyState } from "@/components/states/EmptyState";
import { ErrorBanner } from "@/components/states/ErrorBanner";
import { LoadingSkeleton } from "@/components/states/LoadingSkeleton";
import { STATE_BOX } from "@/components/states/stateStyle";

describe("shared page states (#317)", () => {
  it("loading, empty and error all use the one shared box", () => {
    const { container } = render(
      <>
        <LoadingSkeleton />
        <EmptyState title="Nothing" />
        <ErrorBanner message="Boom" />
      </>,
    );
    const states = container.querySelectorAll("[data-state]");
    expect(states).toHaveLength(3);
    for (const el of states) {
      for (const cls of STATE_BOX.split(" ")) expect(el.className).toContain(cls);
    }
  });

  it("the error state keeps a solid border", () => {
    const { container } = render(<ErrorBanner message="Boom" />);
    expect(container.querySelector("[data-state=error]")!.className).toContain("!border-solid");
  });
});
