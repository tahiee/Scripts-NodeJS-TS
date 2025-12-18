import { Pool } from "pg";
import { config } from "dotenv";
import { logger } from "../src/utils/logger.util";

config();

const OLD_DATABASE_URL = process.env.OLD_DATABASE_URL;
const NEW_DATABASE_URL = process.env.CONNECTION_URL;

if (!OLD_DATABASE_URL) {
  logger.error("OLD_DATABASE_URL is not set in .env file");
  process.exit(1);
}

if (!NEW_DATABASE_URL) {
  logger.error("CONNECTION_URL is not set in .env file");
  process.exit(1);
}

const oldPool = new Pool({ connectionString: OLD_DATABASE_URL });
const newPool = new Pool({ connectionString: NEW_DATABASE_URL });

interface TableInfo {
  table_name: string;
}
async function getTables(pool: Pool): Promise<string[]> {
  const result = await pool.query<TableInfo>(`
    SELECT table_name 
    FROM information_schema.tables 
    WHERE table_schema = 'public' 
    AND table_type = 'BASE TABLE'
    ORDER BY table_name;
  `);
  return result.rows.map((row) => row.table_name);
}

async function sortTablesByDependencies(
  _pool: Pool,
  tables: string[]
): Promise<string[]> {
  // Define known dependency order (base tables first, then dependent tables)
  const dependencyOrder: { [key: string]: number } = {
    // Base tables (no dependencies)
    users: 1,
    organizations: 2,
    subscription_plans: 3,
    // Tables that depend on users/organizations
    user_organizations: 10,
    subscriptions: 10,
    clients: 10,
    projects: 10,
    tasks: 10,
    invoices: 10,
    payment_links: 10,
    calendar_events: 10,
    time_entries: 10,
    // Other tables
    account: 5,
    session: 5,
    verification: 5,
    two_factor: 5,
    two_factor_backup_codes: 5,
    // Logs and activity tables (usually depend on other tables)
    audit_logs: 20,
    recent_activities: 20,
    notifications: 20,
    // Support and management
    support_tickets: 15,
    invitations: 15,
    user_management: 15,
    subadmin: 15,
    // Comments and other relations
    project_comments: 15,
    newsletter_subscribers: 5,
    throttle: 5,
    throttle_insight: 5,
  };

  // Sort tables by dependency order
  const sorted = tables.sort((a, b) => {
    const orderA = dependencyOrder[a] || 100;
    const orderB = dependencyOrder[b] || 100;
    if (orderA !== orderB) {
      return orderA - orderB;
    }
    // If same order, maintain alphabetical
    return a.localeCompare(b);
  });

  return sorted;
}

/**
 * Disable foreign key constraints temporarily
 */
async function disableConstraints(pool: Pool): Promise<void> {
  try {
    await pool.query("SET session_replication_role = 'replica';");
    logger.info("Foreign key constraints disabled");
  } catch (error) {
    logger.warn("Could not disable constraints (might not be needed):", error);
  }
}

/**
 * Enable foreign key constraints
 */
async function enableConstraints(pool: Pool): Promise<void> {
  try {
    await pool.query("SET session_replication_role = 'origin';");
    logger.info("Foreign key constraints enabled");
  } catch (error) {
    logger.warn("Could not enable constraints:", error);
  }
}

/**
 * Get table row count
 */
async function getRowCount(pool: Pool, tableName: string): Promise<number> {
  const result = await pool.query(`SELECT COUNT(*) as count FROM ${tableName}`);
  return parseInt(result.rows[0].count);
}

/**
 * Copy data from one table to another
 */
async function copyTable(
  oldPool: Pool,
  newPool: Pool,
  tableName: string
): Promise<void> {
  try {
    // Get all data from old table
    const oldData = await oldPool.query(`SELECT * FROM ${tableName}`);
    const rowCount = oldData.rows.length;

    if (rowCount === 0) {
      logger.info(`Table ${tableName}: No data to copy`);
      return;
    }

    // Get column names from first row
    const columns = Object.keys(oldData.rows[0]);
    const columnList = columns.join(", ");
    const placeholders = columns.map((_, i) => `$${i + 1}`).join(", ");

    // Clear existing data in new table (optional - comment out if you want to keep existing data)
    await newPool.query(`TRUNCATE TABLE ${tableName} CASCADE`);

    // Insert data in batches for better performance
    const batchSize = 100;
    let inserted = 0;
    let failed = 0;

    for (let i = 0; i < oldData.rows.length; i += batchSize) {
      const batch = oldData.rows.slice(i, i + batchSize);

      for (const row of batch) {
        try {
          const values = columns.map((col) => {
            const value = row[col];
            // Handle null, undefined, and special types
            if (value === null || value === undefined) {
              return null;
            }
            // Handle JSON/JSONB columns
            if (typeof value === "object" && !(value instanceof Date)) {
              return JSON.stringify(value);
            }
            // Handle Date objects
            if (value instanceof Date) {
              return value;
            }
            return value;
          });

          await newPool.query(
            `INSERT INTO ${tableName} (${columnList}) VALUES (${placeholders})`,
            values
          );
          inserted++;
        } catch (rowError: any) {
          failed++;
          logger.warn(
            `Failed to insert row ${i + 1} in ${tableName}: ${rowError.message}`
          );
          // Log first few failed rows for debugging
          if (failed <= 3) {
            logger.warn(`Failed row data: ${JSON.stringify(row, null, 2)}`);
          }
        }
      }

      logger.info(
        `Table ${tableName}: Copied ${inserted}/${rowCount} rows... (${failed} failed)`
      );
    }

    // Verify row count
    const newRowCount = await getRowCount(newPool, tableName);
    logger.info(
      `✓ Table ${tableName}: ${inserted} rows copied successfully (${newRowCount} total in new DB, ${failed} failed)`
    );

    if (failed > 0) {
      logger.warn(
        `⚠ Table ${tableName}: ${failed} rows failed to copy. Check logs above for details.`
      );
    }
  } catch (error: any) {
    logger.error(`Error copying table ${tableName}:`);
    logger.error(`Error message: ${error.message}`);
    logger.error(`Error code: ${error.code}`);
    logger.error(`Error detail: ${error.detail}`);
    logger.error(`Error stack: ${error.stack}`);
    throw error;
  }
}

/**
 * Main migration function
 */
async function migrateDatabase(): Promise<void> {
  logger.info("Starting database migration...");
  logger.info(`Old DB: ${OLD_DATABASE_URL?.substring(0, 30)}...`);
  logger.info(`New DB: ${NEW_DATABASE_URL?.substring(0, 30)}...`);

  try {
    // Test connections
    logger.info("Testing database connections...");
    await oldPool.query("SELECT 1");
    await newPool.query("SELECT 1");
    logger.info("✓ Both database connections successful");

    // Get all tables from old database
    logger.info("Fetching table list from old database...");
    const tables = await getTables(oldPool);
    logger.info(`Found ${tables.length} tables: ${tables.join(", ")}`);

    if (tables.length === 0) {
      logger.warn("No tables found in old database");
      return;
    }

    // Sort tables by dependencies (base tables first)
    const sortedTables = await sortTablesByDependencies(oldPool, tables);
    logger.info(
      `\nTables will be copied in this order (respecting dependencies):\n${sortedTables.join(
        ", "
      )}`
    );

    // Disable constraints in new database for faster insertion
    await disableConstraints(newPool);

    // Copy each table
    logger.info("\nStarting data copy...");
    for (const table of sortedTables) {
      logger.info(`\nCopying table: ${table}`);
      await copyTable(oldPool, newPool, table);
    }

    // Re-enable constraints
    await enableConstraints(newPool);

    logger.info("\n✓ Database migration completed successfully!");
  } catch (error: any) {
    logger.error("Migration failed:", error);
    throw error;
  } finally {
    await oldPool.end();
    await newPool.end();
    logger.info("Database connections closed");
  }
}

// Run migration
migrateDatabase()
  .then(() => {
    logger.info("Migration script finished");
    process.exit(0);
  })
  .catch((error) => {
    logger.error("Migration script failed:", error);
    process.exit(1);
  });
