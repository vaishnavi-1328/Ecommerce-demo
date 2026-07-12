/*
 * config.js — API endpoint configuration
 *
 * WHY A SEPARATE CONFIG FILE?
 *   The API Gateway URL is not known until CDK deploys ApiStack.
 *   We can't hardcode it at build time. Two approaches:
 *
 *   A) Build-time injection: `REACT_APP_API_URL=https://... npm run build`
 *      → value baked into the JS bundle at build time.
 *      Requires a rebuild every time the URL changes.
 *      Simple, works well for CI/CD pipelines.
 *
 *   B) Runtime config: fetch /config.json from S3 on app start.
 *      → URL lives in a JSON file deployed separately from the React bundle.
 *      Change the URL without rebuilding. Slower initial load (+1 HTTP request).
 *
 *   We use Option A (environment variable) because CDK outputs the URL
 *   to outputs.json after deployment, and our deploy script reads it.
 *   See scripts/deploy_dashboard.sh for how REACT_APP_API_URL is set.
 *
 * HOW REACT ENVIRONMENT VARIABLES WORK:
 *   Any variable prefixed with REACT_APP_ is embedded into the bundle at
 *   build time by create-react-app's webpack config.
 *   process.env.REACT_APP_API_URL is replaced with the literal string
 *   at build time — it's not a runtime lookup.
 *
 *   Security: never put secrets in REACT_APP_ variables. They are visible
 *   in the compiled JavaScript bundle (anyone can view source and read them).
 *   API Gateway URL is fine — it's a public endpoint by design.
 */

// Falls back to localhost:3001 for local development
// (you'd run a local mock server or use AWS API URL directly during dev)
export const API_URL = process.env.REACT_APP_API_URL || 'http://localhost:3001';

// How often the dashboard polls DynamoDB for fresh KPIs (milliseconds)
// 5s is a good balance: fresh enough to look live, cheap enough on DynamoDB reads.
// DynamoDB PAY_PER_REQUEST: 12 reads/min × 60min × 24hr × 30day × $0.25/million = $0.001/month
export const POLL_INTERVAL_MS = 5000;

// Maximum data points to show on sparkline charts
export const MAX_HISTORY_POINTS = 60;
