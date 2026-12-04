import { render, screen } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { describe, expect, it, vi } from "vitest";

import { RequireAuth } from "@/components/RequireAuth";

let bootstrapState = {
  boot_state: "normal",
  needs_setup: false,
  needs_broker_credentials: false,
  needs_sec_user_agent: true,
};
vi.mock("@/lib/session", () => ({
  useSession: () => ({ status: "authenticated", bootstrapState }),
}));

function renderAt(path: string) {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <Routes>
        <Route path="/setup/broker" element={<div>broker</div>} />
        <Route path="/setup/data-sources" element={<div>data-sources</div>} />
        <Route
          path="/"
          element={
            <RequireAuth>
              <div>app</div>
            </RequireAuth>
          }
        />
      </Routes>
    </MemoryRouter>,
  );
}

describe("RequireAuth SEC gate (#1280)", () => {
  it("redirects to /setup/data-sources while the SEC email is the placeholder", () => {
    renderAt("/");
    expect(screen.getByText("data-sources")).toBeTruthy();
  });

  it("lets the app through once the SEC email is stored", () => {
    bootstrapState = { ...bootstrapState, needs_sec_user_agent: false };
    renderAt("/");
    expect(screen.getByText("app")).toBeTruthy();
  });

  it("sends missing eToro credentials to /setup/broker first", () => {
    bootstrapState = {
      ...bootstrapState,
      needs_broker_credentials: true,
      needs_sec_user_agent: true,
    };
    renderAt("/");
    expect(screen.getByText("broker")).toBeTruthy();
  });
});
