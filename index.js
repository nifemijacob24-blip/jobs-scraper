import { Client } from 'pg';
import axios from 'axios';
import cron from 'node-cron';
import dotenv from 'dotenv';

// Load the secret variables from your .env file
dotenv.config();

const delay = (ms) => new Promise(resolve => setTimeout(resolve, ms));

async function fetchAndSaveJobs() {
    // Moved inside so it creates a fresh connection every time the cron job triggers
    const dbClient = new Client({
        connectionString: process.env.DATABASE_URL,
        ssl: {
            rejectUnauthorized: false
        }
    });

    try {
        await dbClient.connect();
        console.log('✅ Connected to PostgreSQL for scheduled sync.');

        const tokenResult = await dbClient.query('SELECT token FROM jobtoken;');
        const tokens = tokenResult.rows.map(row => row.token);
        
        console.log(`Found ${tokens.length} companies to process.`);

        for (const company of tokens) {
            console.log(`\nFetching jobs for: ${company}...`);
            
            try {
                const apiUrl = `https://boards-api.greenhouse.io/v1/boards/${company}/jobs?content=true`;
                const response = await axios.get(apiUrl);
                const allJobs = response.data.jobs;

                // Filter the API response to ONLY keep remote jobs
                const remoteJobs = allJobs ? allJobs.filter(job => {
                    const loc = job.location && job.location.name ? job.location.name.toLowerCase() : 'remote';
                    return loc.includes('remote') || loc.includes('anywhere');
                }) : [];

                // If no remote jobs exist, clear the company's active roles
                if (remoteJobs.length === 0) {
                    const deleteRes = await dbClient.query('DELETE FROM jobs WHERE company_token = $1', [company]);
                    console.log(`Removed ${deleteRes.rowCount} non-remote or expired jobs for ${company}.`);
                    continue;
                }

                const activeJobIds = remoteJobs.map(job => job.id.toString());
                let savedCount = 0;

                for (const job of remoteJobs) {
                    const location = job.location ? job.location.name : 'Remote';
                    const department = job.departments && job.departments.length > 0 ? job.departments[0].name : 'Unspecified';

                    const insertQuery = `
                        INSERT INTO jobs (
                            company_token, greenhouse_id, title, location, 
                            department, apply_url, updated_at, description_html
                        ) 
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                        ON CONFLICT (greenhouse_id) DO NOTHING;
                    `;
                    
                    const values = [ company, job.id.toString(), job.title, location, department, job.absolute_url, job.updated_at, job.content ];
                    const res = await dbClient.query(insertQuery, values);
                    if (res.rowCount > 0) savedCount++;
                }

                const sweepQuery = `
                    DELETE FROM jobs 
                    WHERE company_token = $1 
                    AND NOT (greenhouse_id = ANY($2::varchar[]));
                `;
                
                const sweepRes = await dbClient.query(sweepQuery, [company, activeJobIds]);
                
                console.log(`Added ${savedCount} new remote roles | Removed ${sweepRes.rowCount} expired roles for ${company}.`);

                await delay(2000); 

            } catch (apiError) {
                console.error(`Failed to fetch API for ${company}: ${apiError.message}`);
            }
        }

        console.log('\n✅ Finished processing all remote job boards.');

    } catch (dbError) {
        console.error('Fatal Database Error:', dbError);
    } finally {
        await dbClient.end(); // Safely closes the connection until tomorrow
    }
}

// Schedule for exactly midnight every day
cron.schedule('0 0 * * *', () => {
    console.log('Initiating midnight remote job sync...');
    fetchAndSaveJobs();
});

console.log('Remote job scraper scheduler is active. Waiting for midnight...');

// Uncomment the line below if you want to force it to run immediately upon starting
// fetchAndSaveJobs();