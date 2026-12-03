import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { ApiError } from "@/api/client";
import { saveOpenFigiKey, saveSecUserAgentEmail } from "@/api/bootstrap";
import { DataSourcesSetupPage } from "@/pages/DataSourcesSetupPage";

vi.mock("@/api/bootstrap", () => ({
  saveSecUserAgentEmail: vi.fn(),
  saveOpenFigiKey: vi.fn(),
}));

const refreshBootstrapState = vi.fn();
vi.mock("@/lib/session", () => ({
  useSession: () => ({ refreshBootstrapState }),
}));

const navigate = vi.fn();
vi.mock("react-router-dom", async () => {
  const actual =
    await vi.importActual<typeof import("react-router-dom")>("react-router-dom");
  return { ...actual, useNavigate: () => navigate };
});

const mockSec = vi.mocked(saveSecUserAgentEmail);
const mockKey = vi.mocked(saveOpenFigiKey);

function renderPage() {
  return render(
    <MemoryRouter>
      <DataSourcesSetupPage />
    </MemoryRouter>,
  );
}

beforeEach(() => {
  vi.clearAllMocks();
});

describe("DataSourcesSetupPage", () => {
  it("saves the SEC email then offers the OpenFIGI step", async () => {
    const user = userEvent.setup();
    mockSec.mockResolvedValue({ sec_user_agent_configured: true });
    renderPage();
    await user.type(screen.getByLabelText(/contact email/i), "jane@gmail.com");
    await user.click(screen.getByRole("button", { name: /save & continue/i }));
    await waitFor(() => expect(mockSec).toHaveBeenCalledWith("jane@gmail.com"));
    expect(await screen.findByText(/openfigi api key/i)).toBeTruthy();
  });

  it("shows a placeholder-email message on 422 and stays on step b", async () => {
    const user = userEvent.setup();
    mockSec.mockRejectedValue(new ApiError(422, "unprocessable"));
    renderPage();
    await user.type(screen.getByLabelText(/contact email/i), "dev@example.com");
    await user.click(screen.getByRole("button", { name: /save & continue/i }));
    expect((await screen.findByRole("alert")).textContent).toMatch(/real contact email/i);
    expect(screen.queryByText(/openfigi api key/i)).toBeNull();
  });

  it("skipping OpenFIGI continues without saving a key", async () => {
    const user = userEvent.setup();
    mockSec.mockResolvedValue({ sec_user_agent_configured: true });
    renderPage();
    await user.type(screen.getByLabelText(/contact email/i), "jane@gmail.com");
    await user.click(screen.getByRole("button", { name: /save & continue/i }));
    await user.click(await screen.findByRole("button", { name: /skip/i }));
    await waitFor(() => expect(refreshBootstrapState).toHaveBeenCalled());
    expect(mockKey).not.toHaveBeenCalled();
    expect(navigate).toHaveBeenCalledWith("/", { replace: true });
  });

  it("saves a pasted OpenFIGI key", async () => {
    const user = userEvent.setup();
    mockSec.mockResolvedValue({ sec_user_agent_configured: true });
    mockKey.mockResolvedValue({ openfigi_key_present: true });
    renderPage();
    await user.type(screen.getByLabelText(/contact email/i), "jane@gmail.com");
    await user.click(screen.getByRole("button", { name: /save & continue/i }));
    await user.type(await screen.findByLabelText(/api key/i), "k-123");
    await user.click(screen.getByRole("button", { name: /save & finish/i }));
    await waitFor(() => expect(mockKey).toHaveBeenCalledWith("k-123"));
    expect(navigate).toHaveBeenCalledWith("/", { replace: true });
  });
});
