import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";
import { afterEach, expect, it, vi } from "vitest";
import { RegisterForm } from "./RegisterForm";

vi.mock("../../contexts/auth", () => ({
  useAuth: () => ({ register: vi.fn() }),
}));

afterEach(() => vi.restoreAllMocks());

function LoginDestination() {
  const { pathname, search } = useLocation();
  return <p>{pathname + search}</p>;
}

function renderRegistration() {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  const { container } = render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={["/register?ref=invite"]}>
        <Routes>
          <Route path="/register" element={<RegisterForm />} />
          <Route path="/login" element={<LoginDestination />} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return within(container);
}

it.each([
  ["disabled registration", () => Response.json({ enabled: false })],
  ["an unavailable native registration route", () => new Response(null, { status: 404 })],
] as const)("redirects to login for %s", async (_reason, response) => {
  vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(response());
  const page = renderRegistration();
  expect(await page.findByText("/login?ref=invite")).toBeVisible();
});

it("lets the user retry registration after a service failure", async () => {
  const fetch = vi
    .spyOn(globalThis, "fetch")
    .mockResolvedValueOnce(new Response(null, { status: 503 }))
    .mockResolvedValueOnce(Response.json({ enabled: true }));
  const page = renderRegistration();

  expect(await page.findByRole("alert")).toHaveTextContent(
    "Could not check registration availability",
  );
  await userEvent.click(page.getByRole("button", { name: "Try again" }));
  expect(await page.findByRole("textbox", { name: "Email address" })).toBeVisible();
  expect(fetch).toHaveBeenCalledTimes(2);
});
