import express from 'express';
import cors from 'cors';
import fetch from 'node-fetch';
import * as cheerio from 'cheerio';

const app = express();
const PORT = 3001;

app.use(cors());
app.use(express.json());

// Rate limiting configuration
const RATE_LIMIT_CONFIG = {
    maxRetries: 3,
    initialDelay: 1000,      // Start with 1 second delay
    maxDelay: 10000,         // Max 10 seconds delay
    backoffMultiplier: 2,    // Double delay on each retry
    batchSize: 5,            // Reduced from 10 to be safer
    batchDelay: 1500         // Increased delay between batches
};

// Fetch with retry logic
async function fetchPhoneDataWithRetry(phone, apiKey, retryCount = 0) {
    const url = `https://api.scraperapi.com/?api_key=${apiKey}&url=https://www.peoplesearchnow.com/phone/${phone}`;

    try {
        const res = await fetch(url);

        // Handle rate limiting with exponential backoff
        if (res.status === 429) {
            if (retryCount < RATE_LIMIT_CONFIG.maxRetries) {
                const delay = Math.min(
                    RATE_LIMIT_CONFIG.initialDelay * Math.pow(RATE_LIMIT_CONFIG.backoffMultiplier, retryCount),
                    RATE_LIMIT_CONFIG.maxDelay
                );

                console.log(`Rate limited on ${phone}, waiting ${delay}ms before retry ${retryCount + 1}/${RATE_LIMIT_CONFIG.maxRetries}`);

                await new Promise(resolve => setTimeout(resolve, delay));
                return fetchPhoneDataWithRetry(phone, apiKey, retryCount + 1);
            }

            return {
                phone,
                name: null,
                age: null,
                error: true,
                statusCode: 429,
                reason: 'Rate Limited - Max retries exceeded'
            };
        }

        if (res.status !== 200) {
            return {
                phone,
                name: null,
                age: null,
                error: true,
                statusCode: res.status,
                reason: res.statusText || getStatusReason(res.status)
            };
        }

        const html = await res.text();
        const $ = cheerio.load(html);

        const name = $('p[itemprop="name"]').first().text().trim() || null;

        let age = null;
        $('p').each((_, el) => {
            const label = $(el).find('span').first().text().trim();
            if (label === 'Approximate Age:') {
                const ageText = $(el).find('span').last().text().trim();
                age = ageText ? parseInt(ageText) : null;
            }
        });

        return {
            phone,
            name,
            age,
            error: false
        };
    } catch (err) {
        return {
            phone,
            name: null,
            age: null,
            error: true,
            statusCode: 'N/A',
            reason: err.message
        };
    }
}

function getStatusReason(statusCode) {
    const reasons = {
        429: 'Too Many Requests - Rate Limited',
        500: 'Internal Server Error',
        502: 'Bad Gateway',
        503: 'Service Unavailable',
        504: 'Gateway Timeout',
        400: 'Bad Request',
        403: 'Forbidden',
        404: 'Not Found'
    };
    return reasons[statusCode] || `HTTP Error ${statusCode}`;
}

// Process phones in smaller batches with controlled concurrency
async function processBatch(phones, apiKey) {
    const results = [];

    // Process phones one at a time within the batch to avoid overwhelming the API
    for (const phone of phones) {
        const result = await fetchPhoneDataWithRetry(phone, apiKey);
        results.push(result);

        // Small delay between individual requests within batch
        await new Promise(resolve => setTimeout(resolve, 300));
    }

    return results;
}

// Main scraping endpoint with streaming
app.post('/api/scrape', async (req, res) => {
    const { apiKey, phoneNumbers, rangeSize = 600, minAge = 78, maxAge = 96 } = req.body;

    if (!apiKey) {
        return res.status(400).json({ error: 'API key is required' });
    }

    if (!phoneNumbers || phoneNumbers.length === 0) {
        return res.status(400).json({ error: 'At least one phone number is required' });
    }

    // Set up SSE for progress updates
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');
    res.flushHeaders();

    let totalProcessed = 0;
    let rateLimitHits = 0;

    try {
        for (const basePhone of phoneNumbers) {
            const cleanPhone = basePhone.replace(/[^0-9]/g, '');

            // Generate all phone numbers for this base
            const phonesToProcess = [];
            for (let i = 0; i < rangeSize; i++) {
                const phoneNumber = (parseInt(cleanPhone) + i).toString();
                const formattedPhone = `${phoneNumber.slice(0, 3)}-${phoneNumber.slice(3, 6)}-${phoneNumber.slice(6)}`;
                phonesToProcess.push(formattedPhone);
            }

            // Process in smaller batches with longer delays
            for (let i = 0; i < phonesToProcess.length; i += RATE_LIMIT_CONFIG.batchSize) {
                const batch = phonesToProcess.slice(i, i + RATE_LIMIT_CONFIG.batchSize);

                const batchNum = Math.floor(i / RATE_LIMIT_CONFIG.batchSize) + 1;
                const totalBatches = Math.ceil(phonesToProcess.length / RATE_LIMIT_CONFIG.batchSize);

                console.log(`Processing batch ${batchNum}/${totalBatches} (${batch.length} numbers)`);

                // Process batch with retry logic
                const batchResults = await processBatch(batch, apiKey);

                // Count rate limit hits
                const rateLimited = batchResults.filter(r => r.statusCode === 429).length;
                rateLimitHits += rateLimited;

                // Categorize results
                const batchData = {
                    ageRange: [],
                    otherAges: [],
                    failed: []
                };

                batchResults.forEach(data => {
                    if (data.error) {
                        batchData.failed.push({
                            Number: data.phone,
                            StatusCode: data.statusCode,
                            Reason: data.reason
                        });
                    } else {
                        const record = {
                            Name: data.name || 'Not Found',
                            Number: data.phone,
                            Age: data.age || 0
                        };

                        if (data.age && data.age >= minAge && data.age <= maxAge) {
                            batchData.ageRange.push(record);
                        } else {
                            batchData.otherAges.push(record);
                        }
                    }
                });

                totalProcessed += batchResults.length;

                // Stream batch results immediately
                res.write(`data: ${JSON.stringify({
                    type: 'batch',
                    data: batchData,
                    progress: {
                        processed: totalProcessed,
                        total: phoneNumbers.length * rangeSize,
                        rateLimitHits: rateLimitHits
                    }
                })}\n\n`);

                // Longer delay between batches
                if (i + RATE_LIMIT_CONFIG.batchSize < phonesToProcess.length) {
                    // Increase delay if we're hitting rate limits
                    const adaptiveDelay = rateLimited > 0
                        ? RATE_LIMIT_CONFIG.batchDelay * 2
                        : RATE_LIMIT_CONFIG.batchDelay;

                    console.log(`Waiting ${adaptiveDelay}ms before next batch...`);
                    await new Promise(resolve => setTimeout(resolve, adaptiveDelay));
                }
            }
        }

        // Send completion signal
        res.write(`data: ${JSON.stringify({
            type: 'complete',
            processed: totalProcessed,
            rateLimitHits: rateLimitHits
        })}\n\n`);

    } catch (error) {
        console.error('Scraping error:', error);
        res.write(`data: ${JSON.stringify({
            type: 'error',
            message: error.message
        })}\n\n`);
    }

    res.end();
});

// Health check endpoint
app.get('/api/health', (req, res) => {
    res.json({ status: 'ok' });
});

app.listen(PORT, () => {
    console.log(`Server running on http://localhost:${PORT}`);
    console.log(`Rate limiting: ${RATE_LIMIT_CONFIG.batchSize} requests per batch, ${RATE_LIMIT_CONFIG.batchDelay}ms between batches`);
});