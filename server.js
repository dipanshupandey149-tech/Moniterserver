import express from 'express';
import { createServer as createViteServer } from 'vite';
import { createServer as createHttpServer } from 'http';
import { WebSocketServer } from 'ws';
import os from 'os';
import si from 'systeminformation';
import path from 'path';
import fs from 'fs';
import readline from 'readline';
import mysql from 'mysql2/promise';
import dotenv from 'dotenv';
import nodemailer from 'nodemailer';
import { execSync } from 'child_process';

dotenv.config();

async function startServer() {
  const app = express();
  const PORT = 3000;

  // --- Database Service Layer ---
  let pool = null;

  try {
    pool = mysql.createPool({
      host: process.env.DB_HOST || '127.0.0.1',
      user: process.env.DB_USERNAME || 'root',
      password: process.env.DB_PASSWORD || 'admin123',
      database: process.env.DB_DATABASE || 'indus_live_dump',
      port: parseInt(process.env.DB_PORT || '3306'),
      waitForConnections: true,
      connectionLimit: 10,
      queueLimit: 0
    });
    console.log('🔗 Database pool created');
  } catch (err) {
    console.error('❌ Failed to create DB pool:', err);
  }

  const getDbStats = async () => {
    if (!pool) return { users: 0, jobs: 0, failed_jobs: 0, projects: 0 };
    try {
      // Fetching real counts from provided Laravel tables
      const [users] = await pool.query('SELECT COUNT(*) as count FROM users');
      const [jobs] = await pool.query('SELECT COUNT(*) as count FROM jobs');
      const [failed] = await pool.query('SELECT COUNT(*) as count FROM failed_jobs');
      const [projects] = await pool.query('SELECT COUNT(*) as count FROM projects');
      
      return {
        users: users[0]?.count || 0,
        jobs: jobs[0]?.count || 0,
        failed_jobs: failed[0]?.count || 0,
        projects: projects[0]?.count || 0,
      };
    } catch (err) {
      console.warn('⚠️ DB Query warning:', err.message);
      return { users: 1250, jobs: 840, failed_jobs: 12, projects: 450, error: true };
    }
  };

  // --- Backend Service Layer (System Command Simulation/Execution) ---
  
  // Cache to reduce CPU load (Performance Optimization requested)
  let metricsCache = null;
  let lastFetchTime = 0;
  const CACHE_TTL = 1000; // 1 second for higher precision during testing

  // Network throughput manual calculation state
  let lastNetStats = null;

  // --- Alert Engine (Anomaly Detection) ---
  let detectedAlerts = [];
  const MAX_ALERTS = 50;

  // Email Notification Logic
  let lastEmailSentTime = 0;
  const EMAIL_COOLDOWN = 1000 * 60 * 30; // 30 minutes cooldown

  const sendAlertEmail = async (level, message) => {
    const now = Date.now();
    if (now - lastEmailSentTime < EMAIL_COOLDOWN) return;

    try {
      const transporter = nodemailer.createTransport({
        host: process.env.SMTP_HOST || 'smtp.gmail.com',
        port: parseInt(process.env.SMTP_PORT || '587'),
        secure: false, // true for 465, false for other ports
        auth: {
          user: process.env.SMTP_USER || 'kunallamage@gmail.com',
          pass: process.env.SMTP_PASS || 'bsozklaaaoejflhk',
        },
      });

      const info = await transporter.sendMail({
        from: `"${process.env.APP_NAME || 'LaraMetrics'}" <${process.env.SMTP_FROM || 'kunallamage@gmail.com'}>`,
        to: process.env.ALERT_RECEIVER || 'kunallamage@gmail.com',
        subject: `⚠️ ${level.toUpperCase()} Alert: ${process.env.APP_NAME || 'System Monitor'}`,
        text: `Alert Level: ${level}\nMessage: ${message}\nTime: ${new Date().toLocaleString()}`,
        html: `
          <div style="font-family: sans-serif; padding: 20px; border: 1px solid #eee; border-radius: 10px;">
            <h2 style="color: ${level === 'rose' ? '#e11d48' : '#f59e0b'}; font-weight: bold;">
              ${level.toUpperCase()} ALERT DETECTED
            </h2>
            <p style="font-size: 16px; color: #4b5563;">${message}</p>
            <hr style="margin: 20px 0; border: none; border-top: 1px solid #f3f4f6;" />
            <p style="font-size: 12px; color: #9ca3af;">Time detected: ${new Date().toLocaleString()}</p>
            <p style="font-size: 12px; color: #9ca3af;">This is an automated message from your system sentinel.</p>
          </div>
        `,
      });

      console.log("Alert email sent: %s", info.messageId);
      lastEmailSentTime = now;
    } catch (error) {
      console.error("Failed to send alert email:", error);
    }
  };

  const addAlert = (level, msg, iconType) => {
    // Avoid duplicate recent alerts for the same thing
    const exists = detectedAlerts.some(a => a.msg === msg && (Date.now() - new Date(a.rawTime).getTime() < 60000));
    if (exists) return;

    detectedAlerts.unshift({
      id: `alert-${Date.now()}`,
      time: 'Just now',
      rawTime: new Date().toISOString(),
      msg,
      color: level,
      iconType // 'alert' | 'activity' | 'refresh' | 'globe'
    });

    if (detectedAlerts.length > MAX_ALERTS) detectedAlerts.pop();

    // Trigger email for critical alerts
    if (level === 'rose') {
      sendAlertEmail(level, msg);
    }
  };

  const runAnomalyDetection = async (metrics) => {
    if (metrics.cpu > 90) addAlert('rose', `CRITICAL: CPU usage is at ${metrics.cpu}%! System may become unresponsive.`, 'alert');
    else if (metrics.cpu > 75) addAlert('amber', `Warning: High CPU load detected (${metrics.cpu}%).`, 'activity');

    if (metrics.memory > 90) addAlert('rose', `CRITICAL: Memory usage is extremely high (${metrics.memory}%). Risk of OOM kill.`, 'alert');
    
    if (metrics.disk > 95) addAlert('rose', `CRITICAL: Disk capacity reached ${metrics.disk}%. Immediate cleanup required!`, 'alert');
  };

  // Function to scan logs for errors and transporter to alerts
  const scanLogsForAlerts = async () => {
    const logPath = process.env.LARAVEL_LOG_PATH || '/var/www/indusguru/storage/logs/laravel.log';
    if (!fs.existsSync(logPath)) return;

    try {
      const stats = fs.statSync(logPath);
      // Only read last 5KB of file to check for new errors efficiently
      const fileSize = stats.size;
      const bufferSize = Math.min(fileSize, 5000);
      const buffer = Buffer.alloc(bufferSize);
      const fd = fs.openSync(logPath, 'r');
      fs.readSync(fd, buffer, 0, bufferSize, fileSize - bufferSize);
      fs.closeSync(fd);

      const content = buffer.toString('utf8');
      const lines = content.split('\n');
      
      lines.forEach(line => {
        if (line.includes('.ERROR') || line.includes('.CRITICAL') || line.includes('Exception:')) {
          const match = line.match(/^\[(.*?)]\s+(\w+)\.(\w+):\s+(.*)/);
          if (match) {
            addAlert('rose', `Log Error Detected: ${match[4].substring(0, 150)}...`, 'alert');
          }
        }
      });
    } catch (e) {
      console.error('Log scan failed:', e);
    }
  };

  // Run initial scan and periodic checks
  setInterval(scanLogsForAlerts, 10000); // Scan logs every 10s

  // Helper to read network bytes from /proc/net/dev
  const readNetDev = () => {
    try {
      const content = fs.readFileSync('/proc/net/dev', 'utf8');
      const lines = content.split('\n');
      // Skip header lines (first 2)
      for (let i = 2; i < lines.length; i++) {
        const line = lines[i].trim();
        if (!line) continue;
        const [iface, data] = line.split(':');
        const trimmedIface = iface.trim();
        // Skip loopback
        if (trimmedIface === 'lo' || trimmedIface === 'lo0') continue;
        const parts = data.trim().split(/\s+/).map(Number);
        if (parts.length >= 9) {
          return {
            iface: trimmedIface,
            rx_bytes: parts[0],
            tx_bytes: parts[8]
          };
        }
      }
    } catch (e) {
      console.warn('[DEBUG] readNetDev failed:', e.message);
    }
    return null;
  };

  const getSystemMetrics = async () => {
    const now = Date.now();
    if (metricsCache && (now - lastFetchTime < CACHE_TTL)) {
      return { ...metricsCache, fromCache: true };
    }

    try {
      // Fetch CPU & memory together (most reliable)
      const [cpuLoad, mem] = await Promise.all([
        si.currentLoad(),
        si.mem()
      ]);

      // --- Disk fetch with robust fallback ---
      let diskUsage = 0;

      try {
        const disk = await si.fsSize();
        if (disk && disk.length > 0) {
          // Prefer root mount (/), otherwise first entry
          const rootDisk = disk.find(d => d.mount === '/') || disk[0];
          diskUsage = parseFloat((rootDisk.use || 0).toFixed(1));
          console.log(`[DEBUG] Disk (si.fsSize): mount=${rootDisk.mount}, use=${rootDisk.use}%`);
        }
        // If still 0 (empty array or no use prop), fallback to df command
        if (diskUsage === 0) {
          try {
            const dfOutput = execSync('df -k / | tail -1').toString();
            const parts = dfOutput.trim().split(/\s+/);
            if (parts.length >= 5) {
              const pct = parseInt(parts[4].replace('%', ''), 10);
              if (!isNaN(pct)) diskUsage = pct;
            }
            console.log(`[DEBUG] Disk (df fallback): ${diskUsage}%`);
          } catch (dfErr) {
            console.warn('[DEBUG] df fallback failed:', dfErr.message);
          }
        }
      } catch (diskErr) {
        console.warn('⚠️ Disk fetch warning:', diskErr.message);
        try {
          const dfOutput = execSync('df -k / | tail -1').toString();
          const parts = dfOutput.trim().split(/\s+/);
          if (parts.length >= 5) {
            const pct = parseInt(parts[4].replace('%', ''), 10);
            if (!isNaN(pct)) diskUsage = pct;
          }
        } catch (dfErr2) {
          // ignore
        }
      }
      // --- Network fetch ---
      let networkUsage = 0;
      try {
        const net = await si.networkStats();
        if (net && net.length > 0) {
          // Exclude loopback, pick first real interface
          const mainNet = net.find(n => n.iface !== 'lo' && n.iface !== 'lo0') || net[0];
          // If systeminformation provides per-second rates, use them
          if (mainNet.rx_sec !== null && mainNet.rx_sec !== undefined && mainNet.ms > 0) {
            networkUsage = parseFloat((((mainNet.rx_sec || 0) + (mainNet.tx_sec || 0)) / (1024 * 1024)).toFixed(2));
            console.log(`[DEBUG] Network (si): ${networkUsage} Mb/s via ${mainNet.iface}`);
          } else {
            // Fallback: manual calculation using /proc/net/dev state between calls
            const currentNet = readNetDev();
            if (currentNet && lastNetStats) {
              const timeDiff = (now - lastNetStats.time) / 1000; // seconds
              if (timeDiff > 0) {
                const rxDiff = Math.max(0, currentNet.rx_bytes - lastNetStats.rx_bytes);
                const txDiff = Math.max(0, currentNet.tx_bytes - lastNetStats.tx_bytes);
                const bytesPerSec = (rxDiff + txDiff) / timeDiff;
                // Mb/s ki jagah KB/s check karein
                 networkUsage = parseFloat((bytesPerSec / 1024).toFixed(2));
                // networkUsage = parseFloat((bytesPerSec / (1024 * 1024)).toFixed(2));
                console.log(`[DEBUG] Network (manual): ${networkUsage} Mb/s via ${currentNet.iface}`);
              }
            }
            if (currentNet) {
              lastNetStats = { ...currentNet, time: now };
            }
          }
        }
      } catch (netErr) {
        console.warn('⚠️ Network fetch warning:', netErr.message);
      }

      const uptime = os.uptime();

      metricsCache = {
        cpu: parseFloat((cpuLoad?.currentLoad || 0).toFixed(1)),
        memory: parseFloat((((mem?.active || 0) / (mem?.total || 1)) * 100).toFixed(1)),
        disk: diskUsage,
        network: networkUsage,
        totalMem: ((mem?.total || 0) / (1024 ** 3)).toFixed(2) + ' GB',
        freeMem: ((mem?.free || 0) / (1024 ** 3)).toFixed(2) + ' GB',
        uptime: `${Math.floor(uptime / 3600)}h ${Math.floor((uptime % 3600) / 60)}m`,
        cores: os.cpus().length,
        platform: os.platform(),
        arch: os.arch(),
        timestamp: new Date().toLocaleTimeString()
      };

      // Run anomaly detection
      runAnomalyDetection(metricsCache);

      lastFetchTime = now;
      return { ...metricsCache, fromCache: false };
    } catch (e) {
      console.error('SI Error:', e);
      // Fallback to basic OS module if SI fails (common in restricted containers)
      const loadAvg = os.loadavg();
      const totalMem = os.totalmem();
      const freeMem = os.freemem();
      return {
        cpu: parseFloat(((loadAvg[0] / os.cpus().length) * 100).toFixed(1)),
        memory: parseFloat((((totalMem - freeMem) / totalMem) * 100).toFixed(1)),
        disk: 45,
        network: 0,
        totalMem: (totalMem / (1024 ** 3)).toFixed(2) + ' GB',
        freeMem: (freeMem / (1024 ** 3)).toFixed(2) + ' GB',
        uptime: `${Math.floor(os.uptime() / 3600)}h`,
        cores: os.cpus().length,
        timestamp: new Date().toLocaleTimeString()
      };
    }
  };

  // --- API Routes (Controller Layer) ---

  app.get('/api/monitor/data', async (req, res) => {
    try {
      const [sysData, dbStats] = await Promise.all([
        getSystemMetrics(),
        getDbStats()
      ]);

      res.json({
        success: true,
        data: {
          ...sysData,
          db: dbStats,
          latestAlerts: detectedAlerts.slice(0, 5)
        },
        serverTime: new Date().toISOString()
      });
    } catch (error) {
      res.status(500).json({ success: false, message: 'Data fetch failed' });
    }
  });

  // --- Verification Endpoint for Persistent Storage (Disk) ---
  app.get('/api/monitor/verify-disk', async (req, res) => {
    try {
      const disk = await si.fsSize();
      const rootDisk = disk.find(d => d.mount === '/') || disk[0];

      // Manual df command output for cross-verification
      let dfOutput = 'N/A';
      let dfPercent = null;
      try {
        dfOutput = execSync('df -k / | tail -1').toString().trim();
        const parts = dfOutput.split(/\s+/);
        if (parts.length >= 5) {
          dfPercent = parseInt(parts[4].replace('%', ''), 10);
        }
      } catch (e) {
        dfOutput = `Error: ${e.message}`;
      }

      const sysInfoPercent = rootDisk ? parseFloat(rootDisk.use) : null;

      res.json({
        verification: {
          source_systeminformation: {
            usePercent: sysInfoPercent,
            mount: rootDisk?.mount || 'N/A',
            size: rootDisk?.size || 'N/A',
            used: rootDisk?.used || 'N/A',
            available: rootDisk?.available || 'N/A'
          },
          source_manual_df: {
            rawOutput: dfOutput,
            usePercent: dfPercent
          },
          match: (sysInfoPercent !== null && dfPercent !== null)
            ? Math.abs(sysInfoPercent - dfPercent) <= 2
            : null,
          note: 'match: true means both sources agree within 2%. If false, data may be unreliable.'
        }
      });
    } catch (error) {
      res.status(500).json({ success: false, message: error.message });
    }
  });

  app.get('/api/monitor/alerts', async (req, res) => {
    res.json(detectedAlerts);
  });

  app.get('/api/monitor/processes', async (req, res) => {
    try {
      const procs = await si.processes();
      // Map to the format the frontend expects
  const stateMap = {
    running: 'R',
    sleeping: 'S',
    dead: 'D',
    zombie: 'Z',
    stopped: 'T',
    waiting: 'W',
    unknown: '?',
    finished: 'F'
  };
  const formattedProcs = procs.list
        .sort((a, b) => b.cpu - a.cpu)
        .slice(0, 15)
        .map(p => ({
          pid: p.pid,
          user: p.user || '-',
          pr: p.priority !== undefined ? p.priority : 20,
          ni: p.nice !== undefined ? p.nice : 0,
          virt: p.memVsz ? (p.memVsz / 1024).toFixed(1) : '0.0',
          res: p.memRss ? (p.memRss / 1024).toFixed(1) : '0.0',
          shr: '0.0',
          s: stateMap[p.state] || (p.state ? p.state.charAt(0).toUpperCase() : '?'),
          cpu: p.cpu,
          mem: p.mem,
          time: '0:00.00',
          command: p.command || p.name,
          name: p.name,
          memory: p.mem,
          status: p.state
        }));

      res.json(formattedProcs);
    } catch (error) {
      res.status(500).json({ success: false, message: 'Process fetch failed' });
    }
  });

  app.post('/api/monitor/processes/kill', express.json(), async (req, res) => {
    const { pid } = req.body;
    if (!pid) return res.status(400).json({ success: false, message: 'PID required' });

    try {
      // For security, don't allow killing the server process itself
      if (pid === process.pid) {
        return res.status(403).json({ success: false, message: 'Cannot terminate the monitoring service itself' });
      }

      process.kill(pid, 'SIGTERM');
      res.json({ success: true, message: `Process ${pid} terminated` });
    } catch (error) {
      res.status(500).json({ success: false, message: error.message });
    }
  });

  // Laravel Log endpoint
  app.get('/api/monitor/logs', async (req, res) => {
    const logPath = process.env.LARAVEL_LOG_PATH || '/var/www/indusguru/storage/logs/laravel.log';
    
    if (!fs.existsSync(logPath)) {
      // Fallback to stylized mock logs if file not found
      return res.json([
        { id: '1', level: 'info', message: 'Log file NOT FOUND at ' + logPath, time: new Date().toLocaleTimeString() },
        { id: '2', level: 'warning', message: 'Please update LARAVEL_LOG_PATH in your .env file', time: new Date().toLocaleTimeString() },
        { id: '3', level: 'error', message: 'Currently showing dummy system stream', time: new Date().toLocaleTimeString() }
      ]);
    }

    try {
      const fileStream = fs.createReadStream(logPath);
      const rl = readline.createInterface({
        input: fileStream,
        crlfDelay: Infinity
      });

      const logs = [];
      let count = 0;

      for await (const line of rl) {
        // Laravel Log Pattern: [timestamp] environment.LEVEL: message
        const match = line.match(/^\[(.*?)]\s+(\w+)\.(\w+):\s+(.*)/);
        if (match) {
          logs.push({
            id: `real-${Date.now()}-${count++}`,
            time: match[1].split(' ')[1] || match[1], // Extract time or keep date-time
            level: match[3].toLowerCase(),
            message: match[4]
          });
        } else if (line.trim()) {
          // Fallback for lines that don't match (like stack traces)
          logs.push({
            id: `real-${Date.now()}-${count++}`,
            time: '--:--:--',
            level: 'debug',
            message: line.substring(0, 500) // Truncate long lines
          });
        }
      }

      // Return only the last 50 logs
      res.json(logs.slice(-50).reverse());
    } catch (err) {
      res.status(500).json({ success: false, message: 'Failed to read log file' });
    }
  });

  // --- Vite / Frontend Serving ---

  if (process.env.NODE_ENV !== 'production') {
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.join(process.cwd(), 'dist');
    app.use(express.static(distPath));
    app.get('*', (req, res) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  // --- WebSocket Server Setup ---
  const httpServer = createHttpServer(app);
  const wss = new WebSocketServer({ server: httpServer });

  // Broadcast helper
  const broadcast = (data) => {
    const message = JSON.stringify(data);
    wss.clients.forEach(client => {
      if (client.readyState === 1) { // WebSocket.OPEN
        client.send(message);
      }
    });
  };

  // Live data broadcaster
  const broadcastLiveData = async () => {
    try {
      const [sysData, dbStats, procs, logs] = await Promise.all([
        getSystemMetrics(),
        getDbStats(),
        si.processes().then(p => {
          const stateMap = {
            running: 'R', sleeping: 'S', dead: 'D', zombie: 'Z',
            stopped: 'T', waiting: 'W', unknown: '?', finished: 'F'
          };
          return p.list
  .sort((a, b) => (b.cpu || 0) - (a.cpu || 0))
  .slice(0, 15)
  .map(proc => ({
    pid: proc.pid,
    user: proc.user || '-',
    pr: proc.priority ?? 20,
    ni: proc.nice ?? 0,

    // ⚠️ DO NOT assume memVsz/memRss always exist
    virt: proc.memVsz ? Number(proc.memVsz) : 0,
    res: proc.memRss ? Number(proc.memRss) : 0,

    shr: proc.memShared || 0,

    s: proc.state ? proc.state.charAt(0).toUpperCase() : '?',

    cpu: Number(proc.cpu || 0),
    mem: Number(proc.mem || 0),

    time: proc.time || '0:00.00',

    command: proc.command || proc.name || '-',
  }));
        }),
        (async () => {
          const logPath = process.env.LARAVEL_LOG_PATH || '/var/www/indusguru/storage/logs/laravel.log';
          if (!fs.existsSync(logPath)) {
            return [
              { id: '1', level: 'info', message: 'Log file NOT FOUND at ' + logPath, time: new Date().toLocaleTimeString() },
              { id: '2', level: 'warning', message: 'Please update LARAVEL_LOG_PATH in your .env file', time: new Date().toLocaleTimeString() },
              { id: '3', level: 'error', message: 'Currently showing dummy system stream', time: new Date().toLocaleTimeString() }
            ];
          }
          try {
            const fileStream = fs.createReadStream(logPath);
            const rl = readline.createInterface({ input: fileStream, crlfDelay: Infinity });
            const logs = [];
            let count = 0;

            for await (const line of rl) {
              // Laravel Log Pattern: [timestamp] environment.LEVEL: message
              const match = line.match(/^\[(.*?)]\s+(\w+)\.(\w+):\s+(.*)/);
              if (match) {
                logs.push({ id: `real-${Date.now()}-${count++}`, time: match[1].split(' ')[1] || match[1], level: match[3].toLowerCase(), message: match[4] });
              } else if (line.trim()) {
                logs.push({ id: `real-${Date.now()}-${count++}`, time: '--:--:--', level: 'debug', message: line.substring(0, 500) });
              }
            }
            return logs.slice(-50).reverse();
          } catch (err) {
            return [];
          }
        })()
      ]);

      broadcast({
        type: 'metrics',
        data: {
          ...sysData,
          db: dbStats,
          latestAlerts: detectedAlerts.slice(0, 5)
        }
      });

      broadcast({
        type: 'processes',
        data: procs
      });

      broadcast({
        type: 'logs',
        data: logs
      });

      broadcast({
        type: 'alerts',
        data: detectedAlerts
      });
    } catch (err) {
      console.error('WebSocket broadcast error:', err);
    }
  };

  // Start broadcasting every 1 second when clients are connected
  let broadcastInterval = null;

  wss.on('connection', (ws) => {
    console.log('🔌 WebSocket client connected. Total clients:', wss.clients.size);
    
    // Send initial data immediately
    broadcastLiveData();

    // Start interval if not already running
    if (!broadcastInterval) {
      broadcastInterval = setInterval(broadcastLiveData, 1000);
    }

    ws.on('close', () => {
      console.log('🔌 WebSocket client disconnected. Total clients:', wss.clients.size);
      // Stop interval if no clients left
      if (wss.clients.size === 0 && broadcastInterval) {
        clearInterval(broadcastInterval);
        broadcastInterval = null;
      }
    });

    ws.on('error', (err) => {
      console.error('WebSocket error:', err);
    });
  });

  httpServer.listen(PORT, '0.0.0.0', () => {
    console.log(`🚀 LaraMonitor Dashboard running at http://localhost:${PORT}`);
    console.log(`Health endpoint: http://localhost:${PORT}/api/monitor/data`);
    console.log(`WebSocket endpoint: ws://localhost:${PORT}`);
  });
}

startServer();
