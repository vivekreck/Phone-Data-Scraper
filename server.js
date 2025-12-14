import express from 'express';
import cors from 'cors';
import fetch from 'node-fetch';
import * as cheerio from 'cheerio';

const app = express();
const PORT = 3001;

app.use(cors());
app.use(express.json());

// Fetch + parse single phone number
async function fetchPhoneData(phone, apiKey) {
    const url = `https://api.scraperapi.com/?api_key=${apiKey}&url=https://www.peoplesearchnow.com/phone/${phone}`;

    try {
        const res = await fetch(url);
        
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

// Main scraping endpoint
app.post('/api/scrape', async (req, res) => {
    const { apiKey, phoneNumbers, rangeSize = 600, minAge = 78, maxAge = 96 } = req.body;

    if (!apiKey) {
        return res.status(400).json({ error: 'API key is required' });
    }

    if (!phoneNumbers || phoneNumbers.length === 0) {
        return res.status(400).json({ error: 'At least one phone number is required' });
    }

    const results = {
        ageRange: [],
        otherAges: [],
        failed: [],
        progress: 0,
        total: phoneNumbers.length * rangeSize
    };

    // Set up SSE for progress updates
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');

    let processedCount = 0;

    for (const basePhone of phoneNumbers) {
        const cleanPhone = basePhone.replace(/[^0-9]/g, '');

        for (let i = 0; i < rangeSize; i++) {
            const phoneNumber = (parseInt(cleanPhone) + i).toString();
            const formattedPhone = `${phoneNumber.slice(0, 3)}-${phoneNumber.slice(3, 6)}-${phoneNumber.slice(6)}`;

            await new Promise(resolve => setTimeout(resolve, 100));

            const data = await fetchPhoneData(phoneNumber, apiKey);

            if (data.error) {
                results.failed.push({
                    Number: formattedPhone,
                    StatusCode: data.statusCode,
                    Reason: data.reason
                });
            } else {
                const record = {
                    Name: data.name || 'Not Found',
                    Number: formattedPhone,
                    Age: data.age || 0
                };

                if (data.age && data.age >= minAge && data.age <= maxAge) {
                    results.ageRange.push(record);
                } else {
                    results.otherAges.push(record);
                }
            }

            processedCount++;
            
            // Send progress update every 10 requests
            if (processedCount % 10 === 0) {
                res.write(`data: ${JSON.stringify({
                    type: 'progress',
                    processed: processedCount,
                    total: results.total,
                    ageRangeCount: results.ageRange.length,
                    otherAgesCount: results.otherAges.length,
                    failedCount: results.failed.length
                })}\n\n`);
            }
        }
    }

    // Send final results
    res.write(`data: ${JSON.stringify({
        type: 'complete',
        results: {
            ageRange: results.ageRange,
            otherAges: results.otherAges,
            failed: results.failed
        }
    })}\n\n`);

    res.end();
});

// Health check endpoint
app.get('/api/health', (req, res) => {
    res.json({ status: 'ok' });
});

app.listen(PORT, () => {
    console.log(`Server running on http://localhost:${PORT}`);
});
