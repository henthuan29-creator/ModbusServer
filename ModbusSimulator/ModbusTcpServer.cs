using System;
using System.Buffers.Binary;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Hosting;

namespace ModbusSimulator
{
    public class ModbusTcpServer : BackgroundService
    {
        private readonly IPAddress _listenAddress = IPAddress.Loopback;
        private readonly int _port = 1502;
        private readonly string _logPath = "modbus_server_log.txt";

        // Bộ nhớ ảo cho từng unit
        private readonly ushort[][] _units;

        public ModbusTcpServer()
        {
            // Giả sử hỗ trợ Unit 1 và Unit 2, mỗi unit 1000 register
            _units = new ushort[3][]; // index từ 0 bỏ qua, dùng index = unitId
            for (int i = 0; i < _units.Length; i++)
                _units[i] = new ushort[1000];
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var listener = new TcpListener(_listenAddress, _port);
            listener.Start();
            Console.WriteLine($"Modbus TCP server listening on {_listenAddress}:{_port}");
            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    var client = await listener.AcceptTcpClientAsync(stoppingToken);
                    _ = HandleClientAsync(client, stoppingToken);
                }
            }
            catch (OperationCanceledException) { }
            finally
            {
                listener.Stop();
            }
        }

        private async Task HandleClientAsync(TcpClient client, CancellationToken ct)
        {
            var ep = client.Client.RemoteEndPoint;
            Console.WriteLine($"Client connected: {ep}");
            try
            {
                using var stream = client.GetStream();
                stream.ReadTimeout = 5000;
                stream.WriteTimeout = 5000;

                while (!ct.IsCancellationRequested && client.Connected)
                {
                    // Read MBAP header
                    var header = new byte[7];
                    int read = await ReadExactAsync(stream, header, ct);
                    if (read == 0) break;

                    ushort tid = BinaryPrimitives.ReadUInt16BigEndian(header.AsSpan(0, 2));
                    ushort proto = BinaryPrimitives.ReadUInt16BigEndian(header.AsSpan(2, 2));
                    ushort len = BinaryPrimitives.ReadUInt16BigEndian(header.AsSpan(4, 2));
                    byte unitId = header[6];

                    int toRead = len - 1;
                    if (toRead < 0) break;

                    var remaining = new byte[toRead];
                    if (toRead > 0)
                        await ReadExactAsync(stream, remaining, ct);

                    if (remaining.Length == 0) continue;

                    byte func = remaining[0];

                    if (func == 0x03) // Read Holding Registers
                    {
                        ushort start = 0;
                        ushort qty = 0;
                        if (remaining.Length >= 5)
                        {
                            start = BinaryPrimitives.ReadUInt16BigEndian(remaining.AsSpan(1, 2));
                            qty = BinaryPrimitives.ReadUInt16BigEndian(remaining.AsSpan(3, 2));
                        }

                        int respDataBytes = qty * 2;
                        var respPdu = new byte[2 + respDataBytes];
                        respPdu[0] = 0x03;
                        respPdu[1] = (byte)respDataBytes;

                        // Lấy dữ liệu từ bộ nhớ _units[unitId]
                        for (int i = 0; i < qty; i++)
                        {
                            int addr = start + i;
                            ushort val = (unitId < _units.Length && addr < _units[unitId].Length) ? _units[unitId][addr] : (ushort)0;
                            BinaryPrimitives.WriteUInt16BigEndian(respPdu.AsSpan(2 + i * 2, 2), val);
                        }

                        ushort mbapLen = (ushort)(respPdu.Length + 1);
                        var resp = new byte[7 + respPdu.Length];
                        BinaryPrimitives.WriteUInt16BigEndian(resp.AsSpan(0, 2), tid);
                        BinaryPrimitives.WriteUInt16BigEndian(resp.AsSpan(2, 2), proto);
                        BinaryPrimitives.WriteUInt16BigEndian(resp.AsSpan(4, 2), mbapLen);
                        resp[6] = unitId;
                        Array.Copy(respPdu, 0, resp, 7, respPdu.Length);
                        await stream.WriteAsync(resp, ct);
                    }
                    else if (func == 0x10) // Write Multiple Registers
                    {
                        if (remaining.Length < 6)
                        {
                            await SendExceptionAsync(stream, tid, proto, unitId, func, 3, ct);
                            continue;
                        }

                        ushort start = BinaryPrimitives.ReadUInt16BigEndian(remaining.AsSpan(1, 2));
                        ushort qty = BinaryPrimitives.ReadUInt16BigEndian(remaining.AsSpan(3, 2));
                        byte byteCount = remaining[5];

                        if (remaining.Length < 6 + byteCount)
                        {
                            await SendExceptionAsync(stream, tid, proto, unitId, func, 3, ct);
                            continue;
                        }

                        var data = new byte[byteCount];
                        Array.Copy(remaining, 6, data, 0, byteCount);

                        int regCount = byteCount / 2;
                        var regs = new ushort[regCount];
                        for (int i = 0; i < regCount; i++)
                        {
                            regs[i] = BinaryPrimitives.ReadUInt16BigEndian(data.AsSpan(i * 2, 2));
                        }

                        // Lưu giá trị vào _units[2] (Unit2) theo yêu cầu
                        for (int i = 0; i < regCount; i++)
                        {
                            int addr = start + i;
                            if (addr < _units[2].Length)
                                _units[2][addr] = regs[i];
                        }

                        // Log payload dưới dạng ASCII
                        var asciiBytes = new byte[regCount * 2];
                        for (int i = 0; i < regCount; i++)
                        {
                            asciiBytes[i * 2] = (byte)(regs[i] >> 8);
                            asciiBytes[i * 2 + 1] = (byte)(regs[i] & 0xFF);
                        }
                        int lenAscii = asciiBytes.Length;
                        while (lenAscii > 0 && asciiBytes[lenAscii - 1] == 0) lenAscii--;
                        string payload = lenAscii > 0 ? Encoding.ASCII.GetString(asciiBytes, 0, lenAscii).Trim() : "";

                        string logLine = $"Received WRITE from {ep}: Unit={unitId} Start={start} Qty={qty} Payload=\"{payload}\"";
                        Console.WriteLine(logLine);
                        await File.AppendAllTextAsync(_logPath, $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss}] {logLine}{Environment.NewLine}");

                        // Respond success
                        var respPdu = new byte[5];
                        respPdu[0] = 0x10;
                        BinaryPrimitives.WriteUInt16BigEndian(respPdu.AsSpan(1, 2), start);
                        BinaryPrimitives.WriteUInt16BigEndian(respPdu.AsSpan(3, 2), qty);

                        ushort mbapLen = (ushort)(respPdu.Length + 1);
                        var resp = new byte[7 + respPdu.Length];
                        BinaryPrimitives.WriteUInt16BigEndian(resp.AsSpan(0, 2), tid);
                        BinaryPrimitives.WriteUInt16BigEndian(resp.AsSpan(2, 2), proto);
                        BinaryPrimitives.WriteUInt16BigEndian(resp.AsSpan(4, 2), mbapLen);
                        resp[6] = unitId;
                        Array.Copy(respPdu, 0, resp, 7, respPdu.Length);

                        await stream.WriteAsync(resp, ct);
                    }
                    else
                    {
                        await SendExceptionAsync(stream, tid, proto, unitId, func, 1, ct);
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Client error: {ex.Message}");
            }
            finally
            {
                client.Close();
                Console.WriteLine($"Client disconnected: {ep}");
            }
        }

        private static async Task<int> ReadExactAsync(NetworkStream stream, byte[] buffer, CancellationToken ct)
        {
            int offset = 0;
            int remaining = buffer.Length;
            while (remaining > 0)
            {
                int r = await stream.ReadAsync(buffer.AsMemory(offset, remaining), ct);
                if (r == 0) return 0;
                offset += r;
                remaining -= r;
            }
            return buffer.Length;
        }

        private static async Task SendExceptionAsync(NetworkStream stream, ushort tid, ushort proto, byte unitId, byte func, byte exceptionCode, CancellationToken ct)
        {
            byte exFunc = (byte)(func | 0x80);
            var pdu = new byte[] { exFunc, exceptionCode };
            ushort mbapLen = (ushort)(pdu.Length + 1);
            var resp = new byte[7 + pdu.Length];
            BinaryPrimitives.WriteUInt16BigEndian(resp.AsSpan(0, 2), tid);
            BinaryPrimitives.WriteUInt16BigEndian(resp.AsSpan(2, 2), proto);
            BinaryPrimitives.WriteUInt16BigEndian(resp.AsSpan(4, 2), mbapLen);
            resp[6] = unitId;
            Array.Copy(pdu, 0, resp, 7, pdu.Length);
            await stream.WriteAsync(resp, ct);
        }
    }
}
