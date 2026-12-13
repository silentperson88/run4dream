require("../src/config/env");
const { pool, dbReady } = require("../src/config/db");
const { hashPassword } = require("../src/utils/password");

function readArg(name, fallback = "") {
  const prefix = `--${name}=`;
  const hit = process.argv.slice(2).find((arg) => arg.startsWith(prefix));
  return hit ? hit.slice(prefix.length).trim() : fallback;
}

async function run() {
  const email = readArg("email").toLowerCase();
  const password = readArg("password");
  const name = readArg("name", "Admin User");
  const role = readArg("role", "SUPERADMIN").toUpperCase();

  if (!email || !password) {
    console.error(
      "Usage: node scripts/create-user.js --email=admin@example.com --password=YourPassword --name=\"Admin\" --role=SUPERADMIN",
    );
    process.exitCode = 1;
    return;
  }

  if (!["SUPERADMIN", "USER"].includes(role)) {
    console.error("Invalid --role. Allowed values: SUPERADMIN, USER");
    process.exitCode = 1;
    return;
  }

  await dbReady;
  const passwordHash = await hashPassword(password);

  const { rows } = await pool.query(
    `
      INSERT INTO users (
        name, email, password_hash, role, is_active, is_email_verified, email_verified_at
      )
      VALUES ($1, $2, $3, $4, TRUE, TRUE, NOW())
      ON CONFLICT (email)
      DO UPDATE SET
        name = EXCLUDED.name,
        password_hash = EXCLUDED.password_hash,
        role = EXCLUDED.role,
        is_active = TRUE,
        is_email_verified = TRUE,
        email_verified_at = COALESCE(users.email_verified_at, NOW()),
        updated_at = NOW()
      RETURNING id, name, email, role, is_active, is_email_verified;
    `,
    [name, email, passwordHash, role],
  );

  console.log("User ready:", rows[0]);
}

run()
  .catch((err) => {
    console.error("Failed to create user:", err?.message || err);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      await pool.end();
    } catch (_) {}
  });
