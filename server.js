const express = require('express');
const http = require('http');
const socketIo = require('socket.io');
const mysql = require('mysql2/promise');
const cors = require('cors');
const bodyParser = require('body-parser');
const PDFDocument = require('pdfkit');
const { SerialPort } = require('serialport');
const { ReadlineParser } = require('@serialport/parser-readline');

const app = express();
const server = http.createServer(app);
const io = socketIo(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

app.use(cors());
app.use(bodyParser.json());
app.use(bodyParser.urlencoded({ extended: true }));

// Database Pool
const dbPool = mysql.createPool({
  host: 'localhost',
  user: 'root',
  password: '',
  database: 'co2_detection',
  waitForConnections: true,
  connectionLimit: 10,
  queueLimit: 0
});

// Arduino Serial Connection
let arduinoPort = null;
let parser = null;
let isArduinoConnected = false;

// Current sensor data
let currentData = {
  mq135_ppm: 0,
  mq7_ppm: 0,
  timestamp: new Date().toISOString()
};

// Fungsi untuk parse dan validasi PPM
function parseAndValidatePPM(value) {
  const parsed = parseFloat(value);
  if (isNaN(parsed) || !isFinite(parsed)) {
    return 0;
  }
  return Math.max(0, parsed); // Pastikan tidak negatif
}

// Fungsi connect Arduino
async function connectArduino() {
  try {
    const ports = await SerialPort.list();
    console.log('🔍 Scanning available serial ports...');
    console.log('📋 Found ports:', ports.map(p => `${p.path} (${p.manufacturer || 'Unknown'})`).join(', '));

    const MANUAL_PORT = process.env.ARDUINO_PORT || 'COM4';
    let arduinoPortInfo = ports.find(port => port.path === MANUAL_PORT);

    if (!arduinoPortInfo) {
      arduinoPortInfo = ports.find(port =>
        port.manufacturer &&
        (port.manufacturer.toLowerCase().includes('arduino') ||
         port.manufacturer.toLowerCase().includes('ch340') ||
         port.manufacturer.toLowerCase().includes('ftdi') ||
         port.manufacturer.toLowerCase().includes('wch'))
      );
    }

    if (!arduinoPortInfo) {
      console.log('❌ No serial port available');
      setTimeout(connectArduino, 5000);
      return;
    }

    console.log(`🔌 Attempting to connect to: ${arduinoPortInfo.path}`);

    arduinoPort = new SerialPort({
      path: arduinoPortInfo.path,
      baudRate: 9600,
      autoOpen: false
    });

    parser = arduinoPort.pipe(new ReadlineParser({ delimiter: '\r\n' }));

    arduinoPort.open((err) => {
      if (err) {
        console.error(`❌ Failed to open ${arduinoPortInfo.path}:`, err.message);
        isArduinoConnected = false;
        io.emit('connection-status', { connected: false });
        setTimeout(connectArduino, 5000);
        return;
      }
    });

    arduinoPort.on('open', () => {
      console.log(`✅ Arduino connected successfully on ${arduinoPortInfo.path}`);
      isArduinoConnected = true;
      io.emit('connection-status', { connected: true, port: arduinoPortInfo.path });
    });

    parser.on('data', (data) => {
      try {
        const values = data.trim().split(',');
        
        // Format: ADC_MQ7,ADC_MQ135,PPM_CO,PPM_CO2
        if (values.length === 4) {
          const mq7_ppm = parseAndValidatePPM(values[2]);
          const mq135_ppm = parseAndValidatePPM(values[3]);
          
          currentData = {
            mq7_ppm: parseFloat(mq7_ppm.toFixed(2)),
            mq135_ppm: parseFloat(mq135_ppm.toFixed(2)),
            timestamp: new Date().toISOString()
          };
          
          io.emit('sensor-data', currentData);
          console.log('📊 Data:', currentData);
        }
      } catch (error) {
        console.error('❌ Error parsing data:', error);
      }
    });

    arduinoPort.on('error', (err) => {
      console.error('❌ Serial port error:', err.message);
      isArduinoConnected = false;
      io.emit('connection-status', { connected: false });
    });

    arduinoPort.on('close', () => {
      console.log('⚠️ Arduino disconnected');
      isArduinoConnected = false;
      io.emit('connection-status', { connected: false });
      setTimeout(connectArduino, 5000);
    });

  } catch (error) {
    console.error('❌ Failed to connect Arduino:', error);
    isArduinoConnected = false;
    io.emit('connection-status', { connected: false });
    setTimeout(connectArduino, 5000);
  }
}

// Socket.io events
io.on('connection', (socket) => {
  console.log('🔌 Client connected:', socket.id);

  socket.emit('connection-status', {
    connected: isArduinoConnected,
    port: arduinoPort ? arduinoPort.path : null
  });

  socket.emit('sensor-data', currentData);

  socket.on('disconnect', () => {
    console.log('🔌 Client disconnected:', socket.id);
  });
});

// API: Get all tests
app.get('/api/tests', async (req, res) => {
  try {
    const [rows] = await dbPool.query(
      'SELECT * FROM tests ORDER BY timestamp DESC'
    );
    res.json({ success: true, data: rows });
  } catch (error) {
    console.error('Error fetching tests:', error);
    res.status(500).json({ success: false, error: error.message });
  }
});

// API: Save test
app.post('/api/tests', async (req, res) => {
  try {
    const { nama, merk_motor, nama_motor, cc_motor, nomor_wa, avg_mq135, avg_mq7, max_mq135, max_mq7, test_duration, test_data } = req.body;

    const [result] = await dbPool.query(
      `INSERT INTO tests (nama, merk_motor, nama_motor, cc_motor, nomor_wa, avg_mq135, avg_mq7, max_mq135, max_mq7, test_duration, test_data) 
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [nama, merk_motor, nama_motor, cc_motor, nomor_wa, avg_mq135, avg_mq7, max_mq135, max_mq7, test_duration, JSON.stringify(test_data)]
    );

    res.json({ success: true, id: result.insertId });
  } catch (error) {
    console.error('Error saving test:', error);
    res.status(500).json({ success: false, error: error.message });
  }
});

// API: Delete test
app.delete('/api/tests/:id', async (req, res) => {
  try {
    await dbPool.query('DELETE FROM tests WHERE id = ?', [req.params.id]);
    res.json({ success: true });
  } catch (error) {
    console.error('Error deleting test:', error);
    res.status(500).json({ success: false, error: error.message });
  }
});

// API: Generate PDF - FIXED VERSION
app.get('/api/tests/:id/pdf', async (req, res) => {
  try {
    const [rows] = await dbPool.query('SELECT * FROM tests WHERE id = ?', [req.params.id]);
    
    if (rows.length === 0) {
      return res.status(404).json({ success: false, error: 'Test not found' });
    }

    const test = rows[0];
    const doc = new PDFDocument({ 
      margin: 50,
      size: 'A4',
      info: {
        Title: `Hasil Uji Emisi - ${test.nama}`,
        Author: 'Sistem Monitor Emisi',
        Subject: 'Hasil Uji Emisi Kendaraan'
      }
    });

    // Set response headers
    res.setHeader('Content-Type', 'application/pdf');
    res.setHeader('Content-Disposition', `attachment; filename=test-emisi-${test.nama.replace(/\s/g, '_')}-${test.id}.pdf`);

    // Pipe PDF ke response
    doc.pipe(res);

    // Fungsi helper untuk menggambar garis
    const drawLine = (y) => {
      doc.moveTo(50, y).lineTo(545, y).stroke('#e5e7eb');
    };

    // Header dengan background
    doc.rect(0, 0, 595, 100).fill('#1e3a8a');
    doc.fontSize(24).fillColor('#ffffff').font('Helvetica-Bold')
       .text('HASIL UJI EMISI KENDARAAN', 50, 30, { align: 'center' });
    doc.fontSize(11).fillColor('#dbeafe').font('Helvetica')
       .text(`Tanggal: ${new Date(test.timestamp).toLocaleString('id-ID', {
         weekday: 'long',
         year: 'numeric',
         month: 'long',
         day: 'numeric',
         hour: '2-digit',
         minute: '2-digit'
       })}`, 50, 65, { align: 'center' });

    doc.moveDown(3);

    // Section: Data Pemilik
    let currentY = 130;
    doc.rect(50, currentY, 495, 30).fill('#eff6ff');
    doc.fontSize(14).fillColor('#1e3a8a').font('Helvetica-Bold')
       .text('📋 DATA PEMILIK KENDARAAN', 60, currentY + 8);
    
    currentY += 40;
    doc.fontSize(11).fillColor('#374151').font('Helvetica');
    
    const ownerData = [
      { label: 'Nama Lengkap', value: test.nama },
      { label: 'Merk Kendaraan', value: test.merk_motor },
      { label: 'Nama Kendaraan', value: test.nama_motor },
      { label: 'Kapasitas Mesin', value: `${test.cc_motor} cc` },
      { label: 'Nomor WhatsApp', value: test.nomor_wa }
    ];

    ownerData.forEach((item, index) => {
      doc.font('Helvetica-Bold').text(`${item.label}:`, 60, currentY, { continued: true, width: 150 });
      doc.font('Helvetica').text(`  ${item.value}`, { width: 350 });
      currentY += 20;
    });

    currentY += 10;

    // Section: Hasil Pengujian
    doc.rect(50, currentY, 495, 30).fill('#f0fdf4');
    doc.fontSize(14).fillColor('#15803d').font('Helvetica-Bold')
       .text('📊 HASIL PENGUJIAN', 60, currentY + 8);
    
    currentY += 40;
    doc.fontSize(11).fillColor('#374151').font('Helvetica');

    const minutes = Math.floor(test.test_duration / 60);
    const seconds = test.test_duration % 60;
    
    const testResults = [
      { label: 'Durasi Pengujian', value: `${minutes} menit ${seconds} detik` },
      { label: '', value: '' }, // Spacer
      { label: 'Rata-rata MQ-135 (CO₂/NH₃)', value: `${parseFloat(test.avg_mq135).toFixed(2)} ppm` },
      { label: 'Maksimum MQ-135', value: `${parseFloat(test.max_mq135).toFixed(2)} ppm` },
      { label: '', value: '' }, // Spacer
      { label: 'Rata-rata MQ-7 (CO)', value: `${parseFloat(test.avg_mq7).toFixed(2)} ppm` },
      { label: 'Maksimum MQ-7', value: `${parseFloat(test.max_mq7).toFixed(2)} ppm` }
    ];

    testResults.forEach((item) => {
      if (item.label === '') {
        currentY += 5;
        return;
      }
      doc.font('Helvetica-Bold').text(`${item.label}:`, 60, currentY, { continued: true, width: 200 });
      doc.font('Helvetica').text(`  ${item.value}`, { width: 300 });
      currentY += 20;
    });

    currentY += 10;

    // Section: Status Emisi dengan warna
    doc.rect(50, currentY, 495, 30).fill('#fef3c7');
    doc.fontSize(14).fillColor('#92400e').font('Helvetica-Bold')
       .text('⚠️ STATUS EMISI', 60, currentY + 8);
    
    currentY += 45;

    const statusMQ135 = test.avg_mq135 > 400 ? 'BAHAYA' : test.avg_mq135 > 280 ? 'WASPADA' : 'NORMAL';
    const statusMQ7 = test.avg_mq7 > 200 ? 'BAHAYA' : test.avg_mq7 > 140 ? 'WASPADA' : 'NORMAL';
    
    const colorMQ135 = statusMQ135 === 'BAHAYA' ? '#dc2626' : statusMQ135 === 'WASPADA' ? '#ea580c' : '#16a34a';
    const colorMQ7 = statusMQ7 === 'BAHAYA' ? '#dc2626' : statusMQ7 === 'WASPADA' ? '#ea580c' : '#16a34a';

    // Status MQ-135
    doc.fontSize(11).fillColor('#374151').font('Helvetica-Bold')
       .text('Status MQ-135 (CO₂/NH₃):', 60, currentY);
    doc.fontSize(12).fillColor(colorMQ135).font('Helvetica-Bold')
       .text(statusMQ135, 220, currentY);
    
    currentY += 25;

    // Status MQ-7
    doc.fontSize(11).fillColor('#374151').font('Helvetica-Bold')
       .text('Status MQ-7 (CO):', 60, currentY);
    doc.fontSize(12).fillColor(colorMQ7).font('Helvetica-Bold')
       .text(statusMQ7, 220, currentY);

    currentY += 30;

    // Rekomendasi berdasarkan status
    if (statusMQ135 === 'BAHAYA' || statusMQ7 === 'BAHAYA') {
      doc.rect(50, currentY, 495, 60).fill('#fee2e2');
      doc.fontSize(10).fillColor('#991b1b').font('Helvetica-Bold')
         .text('⚠️ PERINGATAN:', 60, currentY + 10);
      doc.font('Helvetica')
         .text('Kendaraan Anda menghasilkan emisi yang melebihi batas aman. Segera lakukan service dan tune-up pada kendaraan Anda.', 60, currentY + 25, { width: 475, align: 'justify' });
      currentY += 70;
    } else if (statusMQ135 === 'WASPADA' || statusMQ7 === 'WASPADA') {
      doc.rect(50, currentY, 495, 60).fill('#fef3c7');
      doc.fontSize(10).fillColor('#92400e').font('Helvetica-Bold')
         .text('⚠️ PERHATIAN:', 60, currentY + 10);
      doc.font('Helvetica')
         .text('Emisi kendaraan Anda mendekati batas aman. Disarankan untuk melakukan pengecekan rutin dan perawatan berkala.', 60, currentY + 25, { width: 475, align: 'justify' });
      currentY += 70;
    } else {
      doc.rect(50, currentY, 495, 50).fill('#dcfce7');
      doc.fontSize(10).fillColor('#166534').font('Helvetica-Bold')
         .text('✅ STATUS BAIK:', 60, currentY + 10);
      doc.font('Helvetica')
         .text('Emisi kendaraan Anda dalam batas normal. Lanjutkan perawatan rutin untuk menjaga performa optimal.', 60, currentY + 25, { width: 475, align: 'justify' });
      currentY += 60;
    }

    // Footer
    const footerY = 750;
    drawLine(footerY - 10);
    doc.fontSize(8).fillColor('#6b7280').font('Helvetica')
       .text('Dokumen ini dihasilkan secara otomatis oleh Sistem Monitor Emisi Kendaraan', 50, footerY, { align: 'center' });
    doc.text(`ID Dokumen: EMI-${test.id}-${new Date(test.timestamp).getTime()}`, 50, footerY + 15, { align: 'center' });
    doc.text(`Dicetak pada: ${new Date().toLocaleString('id-ID')}`, 50, footerY + 28, { align: 'center' });

    // Finalize PDF
    doc.end();

    console.log(`✅ PDF generated for test ID: ${test.id}`);

  } catch (error) {
    console.error('❌ Error generating PDF:', error);
    if (!res.headersSent) {
      res.status(500).json({ success: false, error: error.message });
    }
  }
});

// API status Arduino
app.get('/api/status', (req, res) => {
  res.json({
    connected: isArduinoConnected,
    port: arduinoPort ? arduinoPort.path : null,
    currentData: currentData,
    timestamp: new Date().toISOString()
  });
});

// Jalankan server
const PORT = process.env.PORT || 3001;
server.listen(PORT, () => {
  console.log(`🚀 Server running on: http://localhost:${PORT}`);
  console.log(`📡 WebSocket enabled`);
  console.log(`🔌 Arduino status: ⏳ Waiting for connection...\n`);
  connectArduino();
});