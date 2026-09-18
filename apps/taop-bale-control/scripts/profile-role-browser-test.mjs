#!/usr/bin/env node

import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { spawn } from "node:child_process";
import { PGlite } from "@electric-sql/pglite";
import { chromium } from "playwright";

const projectRoot = resolve(import.meta.dirname, "..");
const viteEntry = resolve(projectRoot, "node_modules/vite/bin/vite.js");

async function seedDatabase(dataDir, profiles) {
  const db = new PGlite({ dataDir });
  await db.waitReady;
  for (const name of readdirSync(resolve(projectRoot, "migrations"))
    .filter((file) => file.endsWith(".sql"))
    .sort()) {
    await db.exec(readFileSync(resolve(projectRoot, "migrations", name), "utf8"));
  }
  await db.query("insert into seed_meta (key, value) values ('demo_data', '1')");
  for (const profile of profiles) {
    await db.query(
      `insert into app_profiles (user_id, email, display_name, role, active)
       values ($1, $2, $3, $4, true)`,
      [profile.userId, profile.email, profile.name, profile.role],
    );
  }
  await db.close();
}

async function readRole(dataDir, userId) {
  const db = new PGlite({ dataDir });
  await db.waitReady;
  const result = await db.query("select role from app_profiles where user_id = $1", [userId]);
  await db.close();
  return result.rows[0]?.role;
}

async function readProfiles(dataDir) {
  const db = new PGlite({ dataDir });
  await db.waitReady;
  const result = await db.query(
    "select user_id, role, active from app_profiles order by user_id",
  );
  await db.close();
  return result.rows;
}

async function waitForServer(url, child, logs) {
  const deadline = Date.now() + 45_000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`Vite exited before becoming ready.\n${logs.join("")}`);
    }
    try {
      const response = await fetch(url);
      if (response.ok) return;
    } catch {
      // The isolated server is still starting.
    }
    await new Promise((resolveDelay) => setTimeout(resolveDelay, 200));
  }
  throw new Error(`Timed out waiting for Vite.\n${logs.join("")}`);
}

async function stopServer(child) {
  if (child.exitCode !== null) return;
  child.kill("SIGTERM");
  await Promise.race([
    new Promise((resolveExit) => child.once("exit", resolveExit)),
    new Promise((resolveDelay) => setTimeout(resolveDelay, 5_000)),
  ]);
  if (child.exitCode === null) child.kill("SIGKILL");
}

async function runScenario(browser, scenario, index) {
  const tempRoot = mkdtempSync(join(tmpdir(), "taop-profile-role-"));
  const dataDir = resolve(tempRoot, "pglite");
  const port = 8181 + index;
  const url = `http://127.0.0.1:${port}/users`;
  const logs = [];
  let server;

  try {
    await seedDatabase(dataDir, scenario.profiles);
    const env = { ...process.env };
    delete env.DATABASE_URL;
    env.VITE_AUTH_ENABLED = "false";
    env.PGLITE_DATA_DIR = dataDir;
    server = spawn(
      process.execPath,
      [viteEntry, "dev", "--host", "127.0.0.1", "--port", String(port), "--strictPort"],
      { cwd: projectRoot, env, stdio: ["ignore", "pipe", "pipe"] },
    );
    server.stdout.on("data", (chunk) => logs.push(chunk.toString()));
    server.stderr.on("data", (chunk) => logs.push(chunk.toString()));
    await waitForServer(url, server, logs);

    const page = await browser.newPage();
    const network = [];
    page.on("response", (response) => {
      if (response.request().method() === "POST") {
        network.push(`${response.status()} ${response.url()}`);
      }
    });
    page.on("requestfailed", (request) => {
      network.push(`FAILED ${request.method()} ${request.url()} ${request.failure()?.errorText}`);
    });
    await page.goto(url, { waitUntil: "networkidle" });
    const roleSelect = page.getByLabel(`Role for ${scenario.targetName}`);
    await roleSelect.selectOption(scenario.newRole);

    const expectedToast = scenario.error ?? "Role updated";
    try {
      const toast = page.locator("[data-sonner-toast]").first();
      await toast.waitFor();
      assert.equal((await toast.innerText()).trim(), expectedToast);
    } catch (error) {
      const toasts = await page.locator("[data-sonner-toast]").allInnerTexts();
      const selectedRole = await roleSelect.inputValue();
      await page.close();
      await stopServer(server);
      server = undefined;
      const profiles = await readProfiles(dataDir);
      throw new Error(
        `Expected toast ${JSON.stringify(expectedToast)}; observed ${JSON.stringify(toasts)}; ` +
          `selected role ${JSON.stringify(selectedRole)}; profiles ${JSON.stringify(profiles)}; ` +
          `network ${JSON.stringify(network)}.\n` +
          logs.join(""),
        { cause: error },
      );
    }
    await page.close();
    await stopServer(server);
    server = undefined;

    assert.equal(await readRole(dataDir, scenario.targetId), scenario.expectedRole);
    console.log(`PASS ${scenario.name}`);
  } finally {
    if (server) await stopServer(server);
    rmSync(tempRoot, { recursive: true, force: true });
  }
}

const scenarios = [
  {
    name: "manager cannot assign the administrator role",
    profiles: [
      { userId: "dev-user", email: "manager@test.invalid", name: "Test Manager", role: "manager" },
      { userId: "staff", email: "staff@test.invalid", name: "Test Staff", role: "pricing_clerk" },
    ],
    targetName: "Test Staff",
    targetId: "staff",
    newRole: "administrator",
    error: "Only an administrator can assign or remove the Administrator role",
    expectedRole: "pricing_clerk",
  },
  {
    name: "sole active administrator cannot be demoted",
    profiles: [
      { userId: "dev-user", email: "admin@test.invalid", name: "Sole Administrator", role: "administrator" },
    ],
    targetName: "Sole Administrator",
    targetId: "dev-user",
    newRole: "manager",
    error: "Cannot change the role of the last active administrator",
    expectedRole: "administrator",
  },
  {
    name: "administrator can reassign a second administrator",
    profiles: [
      { userId: "dev-user", email: "admin1@test.invalid", name: "First Administrator", role: "administrator" },
      { userId: "admin-2", email: "admin2@test.invalid", name: "Second Administrator", role: "administrator" },
    ],
    targetName: "Second Administrator",
    targetId: "admin-2",
    newRole: "manager",
    expectedRole: "manager",
  },
];

const browser = await chromium.launch({
  headless: true,
  args: ["--no-sandbox", "--disable-dev-shm-usage"],
});

try {
  const selected = process.argv[2]
    ? scenarios.filter((scenario) => scenario.name.includes(process.argv[2]))
    : scenarios;
  assert.ok(selected.length, `No scenario matched ${JSON.stringify(process.argv[2])}`);
  for (const [index, scenario] of selected.entries()) {
    await runScenario(browser, scenario, index);
  }
} finally {
  await browser.close();
}
