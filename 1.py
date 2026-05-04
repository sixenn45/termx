import asyncio
import logging
import sqlite3
import json
import random
import os
import sys
import gc
from telethon import TelegramClient, events, errors
from telethon.sessions import StringSession
from telethon.tl.types import BotCommand, BotCommandScopeDefault
from telethon.tl.custom import Button
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# ============ KONFIGURASI PATH PORTABLE ============
# Database disimpan di home user agar bisa di Ubuntu dan Termux
HOME_DIR = os.path.expanduser("~/.kanjut")
os.makedirs(HOME_DIR, exist_ok=True)
DB_FILE = os.path.join(HOME_DIR, "bot_sessions.db")

# ============ AMBIL CREDENTIALS ============
def get_credentials():
    """Ambil API_ID, API_HASH, BOT_TOKEN dari environment atau input manual"""
    api_id = os.getenv("API_ID")
    api_hash = os.getenv("API_HASH")
    bot_token = os.getenv("BOT_TOKEN")
    
    # Jika tidak ada di environment, minta input manual
    if not api_id:
        api_id = input("Masukkan API_ID (dari my.telegram.org): ")
    if not api_hash:
        api_hash = input("Masukkan API_HASH (dari my.telegram.org): ")
    if not bot_token:
        bot_token = input("Masukkan BOT_TOKEN (dari @BotFather): ")
    
    return int(api_id), api_hash, bot_token

# Ambil credentials
API_ID, API_HASH, BOT_TOKEN = get_credentials()

if not all([API_ID, API_HASH, BOT_TOKEN]):
    raise ValueError("API_ID, API_HASH, BOT_TOKEN WAJIB diisi!")

# Logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# ============ DATABASE FUNCTIONS (DENGAN FIX MEMORY LEAK) ============
def init_db():
    """Inisialisasi database dengan context manager"""
    with sqlite3.connect(DB_FILE) as conn:
        c = conn.cursor()
        c.execute('''CREATE TABLE IF NOT EXISTS accounts (
                     name TEXT PRIMARY KEY,
                     data TEXT NOT NULL)''')
        conn.commit()
    logger.info(f"Database initialized at {DB_FILE}")

def save_account(name, data):
    """Simpan akun dengan koneksi database yang aman"""
    conn = sqlite3.connect(DB_FILE)
    try:
        c = conn.cursor()
        c.execute("INSERT OR REPLACE INTO accounts (name, data) VALUES (?, ?)", 
                  (name, json.dumps(data)))
        conn.commit()
    finally:
        conn.close()

def load_all_accounts():
    """Load semua akun dengan context manager"""
    with sqlite3.connect(DB_FILE) as conn:
        c = conn.cursor()
        c.execute("SELECT name, data FROM accounts")
        rows = c.fetchall()
        return {name: json.loads(data) for name, data in rows}

def delete_account(name):
    """Hapus akun dengan context manager"""
    with sqlite3.connect(DB_FILE) as conn:
        c = conn.cursor()
        c.execute("DELETE FROM accounts WHERE name = ?", (name,))
        conn.commit()

# INIT DB
init_db()

# LOAD AKUN
akun_data = load_all_accounts()

# CACHE CLIENTS
clients = {}

# TRACKING TASKS UNTUK MEMORY LEAK FIX
spam_tasks = {}
forward_tasks = {}

# BOT CLIENT
bot = TelegramClient('bot', API_ID, API_HASH)

# ============ CLIENT MANAGER ============
async def get_client(name):
    if name not in akun_data:
        return None
    if name not in clients:
        try:
            session_str = akun_data[name]["session"]
            client = TelegramClient(StringSession(session_str), API_ID, API_HASH)
            await client.start()
            clients[name] = client
            logger.info(f"[+] {name} connected")
        except Exception as e:
            logger.error(f"[-] {name} gagal connect: {e}")
            return None
    return clients.get(name)

# ============ SPAM LOOP ============
async def spam_loop(name):
    """Loop untuk spam pesan ke grup"""
    client = await get_client(name)
    if not client:
        logger.error(f"[{name}] Client tidak bisa diinisialisasi")
        return
    
    data = akun_data[name]
    loop_count = 0
    
    while data.get('spam_running', False):
        try:
            if not data.get('pesan_list', []):
                await asyncio.sleep(10)
                continue
            
            pesan = random.choice(data['pesan_list'])
            
            # Kirim serentak ke semua grup
            for grup in data.get('groups', []):
                try:
                    await client.send_message(grup, pesan, silent=True)
                    logger.info(f"[{name}] Spam ke {grup}: {pesan[:50]}...")
                    loop_count += 1
                except errors.FloodWaitError as e:
                    logger.warning(f"[{name}] Flood wait {e.seconds}s")
                    await asyncio.sleep(e.seconds)
                except Exception as e:
                    logger.error(f"[{name}] Error spam ke {grup}: {e}")
            
            # Tunggu delay + jitter setelah kirim ke semua
            delay = data.get('delay', 90) + random.uniform(-data.get('jitter', 20), data.get('jitter', 20))
            await asyncio.sleep(max(1, delay))
            
            # Bersihin memory setiap 100 loop
            if loop_count % 100 == 0:
                gc.collect()
                
        except asyncio.CancelledError:
            logger.info(f"[{name}] Spam loop di-cancel")
            break
        except Exception as e:
            logger.error(f"[{name}] Error di spam loop: {e}")
            await asyncio.sleep(5)
    
    logger.info(f"[{name}] Spam loop berhenti")

# ============ FORWARD LOOP ============
async def forward_loop(name):
    """Loop untuk forward pesan dari channel ke grup"""
    client = await get_client(name)
    if not client:
        logger.error(f"[{name}] Client tidak bisa diinisialisasi")
        return
    
    data = akun_data[name]
    sources = data.get('forward_sources', [])
    
    if not sources:
        logger.info(f"{name}: forward aktif tapi gak ada source → skip")
        return
    
    loop_count = 0
    
    while data.get('forward_running', False):
        try:
            for source in sources:
                try:
                    async for msg in client.iter_messages(source, limit=1):
                        if msg:
                            # Forward serentak ke semua grup
                            for target in data.get('groups', []):
                                await client.forward_messages(target, msg)
                                logger.info(f"[{name}] Forward dari {source} ke {target}")
                                loop_count += 1
                            
                            delay = data.get('forward_delay', 120) + random.uniform(-data.get('jitter', 20), data.get('jitter', 20))
                            await asyncio.sleep(max(1, delay))
                except Exception as e:
                    logger.error(f"Error forward {name} dari {source}: {e}")
            
            await asyncio.sleep(10)
            
            # Bersihin memory setiap 100 loop
            if loop_count % 100 == 0:
                gc.collect()
                
        except asyncio.CancelledError:
            logger.info(f"[{name}] Forward loop di-cancel")
            break
        except Exception as e:
            logger.error(f"[{name}] Error di forward loop: {e}")
            await asyncio.sleep(5)
    
    logger.info(f"[{name}] Forward loop berhenti")

# ============ START ALL LOOPS ============
async def start_loops():
    """Menjalankan semua loop yang aktif"""
    for name in akun_data:
        data = akun_data[name]
        if data.get('spam_running', False):
            if name in spam_tasks and not spam_tasks[name].done():
                spam_tasks[name].cancel()
            spam_tasks[name] = asyncio.create_task(spam_loop(name))
            logger.info(f"Started spam loop for {name}")
            
        if data.get('forward_running', False):
            if name in forward_tasks and not forward_tasks[name].done():
                forward_tasks[name].cancel()
            forward_tasks[name] = asyncio.create_task(forward_loop(name))
            logger.info(f"Started forward loop for {name}")

# ============ MEMORY CLEANER ============
async def memory_cleaner():
    """Bersihin memory tiap jam untuk mencegah memory leak"""
    while True:
        await asyncio.sleep(3600)  # 1 jam
        gc.collect()
        logger.info("🧹 Memory cleaned by GC")
        
        # Log penggunaan RAM
        import psutil
        process = psutil.Process()
        ram_mb = process.memory_info().rss / 1024 / 1024
        logger.info(f"📊 RAM usage: {ram_mb:.1f} MB")

# ============ BOT COMMANDS ============
async def set_bot_commands():
    commands = [
        BotCommand('menu', 'Lihat semua command'),
        BotCommand('addakun', 'Tambah akun'),
        BotCommand('deleteakun', 'Hapus akun'),
        BotCommand('addpesan', 'Tambah pesan spam'),
        BotCommand('deletepesan', 'Hapus semua pesan'),
        BotCommand('addgrup', 'Tambah grup (spam + forward target)'),
        BotCommand('forward_source', 'Tambah channel sumber forward'),
        BotCommand('listgrup', 'Lihat grup'),
        BotCommand('listpesan', 'Lihat pesan'),
        BotCommand('setdelay', 'Atur delay spam'),
        BotCommand('setjitter', 'Atur jitter'),
        BotCommand('setdelay_forward', 'Atur delay forward'),
        BotCommand('spam_on', 'Nyalain spam'),
        BotCommand('spam_off', 'Matikan spam'),
        BotCommand('forward_on', 'Nyalain forward'),
        BotCommand('forward_off', 'Matikan forward'),
        BotCommand('cek_akun', 'Cek akun')
    ]
    try:
        await bot.set_bot_commands(commands, BotCommandScopeDefault())
        logger.info("Commands berhasil diset!")
    except Exception as e:
        logger.error(f"Gagal set commands: {e}")

# COMMAND /MENU
@bot.on(events.NewMessage(pattern=r'^/menu$'))
async def menu(event):
    menu_text = """
**JINX SPAM BOT MENU**

📌 **Manajemen Akun:**
/addakun nama session_string → Tambah akun baru
/deleteakun nama → Hapus akun
/cek_akun → Cek semua akun & status

📌 **Manajemen Pesan:**
/addpesan nama pesan → Tambah pesan spam
/deletepesan nama nomor → Hapus pesan (nomor dari /listpesan)
/listpesan nama → Lihat daftar pesan

📌 **Manajemen Target:**
/addgrup nama @grup → Tambah grup (spam + forward target)
/forward_source nama @channel → Tambah channel sumber forward
/listgrup nama → Lihat daftar grup

📌 **Pengaturan:**
/setdelay nama 90 → Atur delay spam (detik)
/setjitter nama 20 → Atur jitter (±detik)
/setdelay_forward nama 120 → Atur delay forward (detik)

📌 **Kontrol:**
/spam_on nama → Nyalakan spam
/spam_off nama → Matikan spam
/forward_on nama → Nyalakan forward
/forward_off nama → Matikan forward

Gunakan di chat privat dengan bot!
    """
    buttons = [
        [Button.inline("Refresh Menu", b'refresh_menu')],
        [Button.url("Join Channel Jinx", "https://t.me/jinxchannel")]
    ]
    await event.reply(menu_text, buttons=buttons)

@bot.on(events.CallbackQuery(data=b'refresh_menu'))
async def refresh_menu(event):
    await event.answer("Menu di-refresh!")
    await menu(event)

# COMMAND ADD AKUN
@bot.on(events.NewMessage(pattern=r'^/addakun (\S+) (.+)'))
async def add_akun(event):
    name, session_str = event.pattern_match.group(1), event.pattern_match.group(2)
    if name in akun_data:
        await event.reply(f"❌ Akun '{name}' sudah ada!")
        return
    data = {
        "session": session_str,
        "groups": [],
        "pesan_list": [],
        "forward_sources": [],
        "delay": 90,
        "jitter": 20,
        "forward_delay": 120,
        "spam_running": False,
        "forward_running": False
    }
    save_account(name, data)
    akun_data[name] = data
    await event.reply(f"✅ Akun '{name}' ditambahkan!")
    client = await get_client(name)
    if client:
        await event.reply(f"✅ Login berhasil sebagai {name}")
    else:
        await event.reply(f"⚠️ Login gagal, cek session string!")

# COMMAND DELETE AKUN
@bot.on(events.NewMessage(pattern=r'^/deleteakun (\S+)'))
async def delete_akun(event):
    name = event.pattern_match.group(1)
    if name not in akun_data:
        await event.reply(f"❌ Akun '{name}' tidak ditemukan!")
        return
    
    # Cancel tasks jika ada
    if name in spam_tasks and not spam_tasks[name].done():
        spam_tasks[name].cancel()
        del spam_tasks[name]
    if name in forward_tasks and not forward_tasks[name].done():
        forward_tasks[name].cancel()
        del forward_tasks[name]
    
    delete_account(name)
    del akun_data[name]
    if name in clients:
        await clients[name].disconnect()
        del clients[name]
    
    await event.reply(f"✅ Akun '{name}' dihapus!")

# COMMAND ADD PESAN
@bot.on(events.NewMessage(pattern=r'^/addpesan\s+(\S+)', incoming=True))
async def add_pesan(event):
    raw_text = event.raw_text
    command_part = event.pattern_match.group(0)
    pesan = raw_text[len(command_part):].strip()
    
    name = event.pattern_match.group(1)
    
    if name not in akun_data:
        await event.reply("❌ Akun tidak ditemukan!")
        return
    
    if not pesan:
        await event.reply("❌ Pesan kosong! Cara pakai: /addpesan nama lalu enter dan tulis pesannya")
        return
    
    akun_data[name]['pesan_list'].append(pesan)
    save_account(name, akun_data[name])
    await event.reply(f"✅ Pesan berhasil ditambahkan ke {name}\n📏 Panjang: {len(pesan)} karakter\n\n📝 Preview:\n{pesan[:500]}{'...' if len(pesan) > 500 else ''}")

# COMMAND DELETE PESAN
@bot.on(events.NewMessage(pattern=r'^/deletepesan', incoming=True))
async def delete_pesan(event):
    text = event.raw_text.strip()
    
    parts = text[len('/deletepesan'):].strip().split(maxsplit=2)
    
    if len(parts) < 2:
        await event.reply("❌ Cara pakai salah!\nContoh: /deletepesan sox 3\n(3 adalah nomor urut pesan dari /listpesan)")
        return
    
    name = parts[0]
    try:
        index = int(parts[1]) - 1
    except ValueError:
        await event.reply("❌ Nomor urut harus angka! Contoh: /deletepesan sox 3")
        return
    
    if name not in akun_data:
        await event.reply("❌ Akun tidak ditemukan!")
        return
    
    pesan_list = akun_data[name]['pesan_list']
    
    if not pesan_list:
        await event.reply(f"❌ Pesan di {name} sudah kosong!")
        return
    
    if index < 0 or index >= len(pesan_list):
        await event.reply(f"❌ Nomor urut tidak valid! Ada {len(pesan_list)} pesan.\nCek dulu dengan /listpesan {name}")
        return
    
    deleted_pesan = pesan_list.pop(index)
    save_account(name, akun_data[name])
    await event.reply(f"✅ Pesan nomor {index+1} di {name} berhasil dihapus!\n\n📝 Preview yang dihapus:\n{deleted_pesan[:500]}{'...' if len(deleted_pesan) > 500 else ''}")

# COMMAND ADD GRUP
@bot.on(events.NewMessage(pattern=r'^/addgrup (\S+) (.+)'))
async def add_grup(event):
    name, grup = event.pattern_match.group(1), event.pattern_match.group(2)
    if name not in akun_data:
        await event.reply("❌ Akun tidak ditemukan!")
        return
    if grup not in akun_data[name]['groups']:
        akun_data[name]['groups'].append(grup)
        save_account(name, akun_data[name])
        await event.reply(f"✅ Grup {grup} ditambahkan ke {name} (spam + forward target)")
    else:
        await event.reply(f"⚠️ Grup {grup} sudah ada di {name}")

# COMMAND ADD SOURCE FORWARD
@bot.on(events.NewMessage(pattern=r'^/forward_source (\S+) (.+)'))
async def forward_source(event):
    name, source = event.pattern_match.group(1), event.pattern_match.group(2)
    if name not in akun_data:
        await event.reply("❌ Akun tidak ditemukan!")
        return
    if source not in akun_data[name]['forward_sources']:
        akun_data[name]['forward_sources'].append(source)
        save_account(name, akun_data[name])
        await event.reply(f"✅ Channel sumber {source} ditambahkan ke {name}")
    else:
        await event.reply(f"⚠️ Channel {source} sudah ada di {name}")

# COMMAND LIST GRUP
@bot.on(events.NewMessage(pattern=r'^/listgrup (\S+)'))
async def list_grup(event):
    name = event.pattern_match.group(1)
    if name not in akun_data:
        await event.reply("❌ Akun tidak ditemukan!")
        return
    groups = akun_data[name]['groups']
    if groups:
        await event.reply(f"📋 Grup {name}:\n" + "\n".join(f"• {g}" for g in groups))
    else:
        await event.reply(f"📋 Grup {name}: Kosong")

# COMMAND LIST PESAN
@bot.on(events.NewMessage(pattern=r'^/listpesan (\S+)'))
async def list_pesan(event):
    name = event.pattern_match.group(1)
    if name not in akun_data:
        await event.reply("❌ Akun tidak ditemukan!")
        return
    
    pesan_list = akun_data[name]['pesan_list']
    if not pesan_list:
        await event.reply(f"📋 Pesan {name}: Kosong")
        return
    
    text = f"📋 Daftar pesan {name} ({len(pesan_list)} pesan):\n\n"
    for i, pesan in enumerate(pesan_list, 1):
        preview = pesan.replace('\n', ' ').strip()[:100]
        text += f"{i}. {preview}{'…' if len(pesan) > 100 else ''} (panjang: {len(pesan)} char)\n"
    
    # Kirim dalam beberapa pesan jika terlalu panjang
    if len(text) > 4000:
        for i in range(0, len(text), 4000):
            await event.reply(text[i:i+4000])
    else:
        await event.reply(text)

# COMMAND SET DELAY
@bot.on(events.NewMessage(pattern=r'^/setdelay (\S+) (\d+)'))
async def set_delay(event):
    name, delay = event.pattern_match.group(1), int(event.pattern_match.group(2))
    if name not in akun_data:
        await event.reply("❌ Akun tidak ditemukan!")
        return
    akun_data[name]['delay'] = delay
    save_account(name, akun_data[name])
    await event.reply(f"✅ Delay {name} diatur ke {delay} detik")

# COMMAND SET JITTER
@bot.on(events.NewMessage(pattern=r'^/setjitter (\S+) (\d+)'))
async def set_jitter(event):
    name, jitter = event.pattern_match.group(1), int(event.pattern_match.group(2))
    if name not in akun_data:
        await event.reply("❌ Akun tidak ditemukan!")
        return
    akun_data[name]['jitter'] = jitter
    save_account(name, akun_data[name])
    await event.reply(f"✅ Jitter {name} diatur ke ±{jitter} detik")

# COMMAND SET DELAY FORWARD
@bot.on(events.NewMessage(pattern=r'^/setdelay_forward (\S+) (\d+)'))
async def set_delay_forward(event):
    name, delay = event.pattern_match.group(1), int(event.pattern_match.group(2))
    if name not in akun_data:
        await event.reply("❌ Akun tidak ditemukan!")
        return
    akun_data[name]['forward_delay'] = delay
    save_account(name, akun_data[name])
    await event.reply(f"✅ Forward delay {name} diatur ke {delay} detik")

# COMMAND SPAM ON (DENGAN FIX MEMORY LEAK)
@bot.on(events.NewMessage(pattern=r'^/spam_on (\S+)'))
async def spam_on(event):
    name = event.pattern_match.group(1)
    if name not in akun_data:
        await event.reply("❌ Akun tidak ditemukan!")
        return
    
    # Cancel task lama jika ada
    if name in spam_tasks and not spam_tasks[name].done():
        spam_tasks[name].cancel()
        await asyncio.sleep(0.5)
    
    if not akun_data[name].get('pesan_list'):
        await event.reply("⚠️ Tambahin pesan dulu pake /addpesan!")
        return
    
    if not akun_data[name].get('groups'):
        await event.reply("⚠️ Tambahin grup target dulu pake /addgrup!")
        return
    
    akun_data[name]['spam_running'] = True
    save_account(name, akun_data[name])
    
    # Simpan reference task
    spam_tasks[name] = asyncio.create_task(spam_loop(name))
    await event.reply(f"✅ Spam ON untuk {name}")

# COMMAND SPAM OFF (DENGAN FIX MEMORY LEAK)
@bot.on(events.NewMessage(pattern=r'^/spam_off (\S+)'))
async def spam_off(event):
    name = event.pattern_match.group(1)
    if name not in akun_data:
        await event.reply("❌ Akun tidak ditemukan!")
        return
    
    # Cancel task-nya
    if name in spam_tasks and not spam_tasks[name].done():
        spam_tasks[name].cancel()
        del spam_tasks[name]
    
    akun_data[name]['spam_running'] = False
    save_account(name, akun_data[name])
    await event.reply(f"✅ Spam OFF untuk {name}")

# COMMAND FORWARD ON (DENGAN FIX MEMORY LEAK)
@bot.on(events.NewMessage(pattern=r'^/forward_on (\S+)'))
async def forward_on(event):
    name = event.pattern_match.group(1)
    if name not in akun_data:
        await event.reply("❌ Akun tidak ditemukan!")
        return
    
    if not akun_data[name].get('forward_sources'):
        await event.reply("⚠️ Tambahin source channel dulu pake /forward_source!")
        return
    
    if not akun_data[name].get('groups'):
        await event.reply("⚠️ Tambahin grup target dulu pake /addgrup!")
        return
    
    # Cancel task lama jika ada
    if name in forward_tasks and not forward_tasks[name].done():
        forward_tasks[name].cancel()
        await asyncio.sleep(0.5)
    
    akun_data[name]['forward_running'] = True
    save_account(name, akun_data[name])
    
    # Simpan reference task
    forward_tasks[name] = asyncio.create_task(forward_loop(name))
    await event.reply(f"✅ Forward ON untuk {name}")

# COMMAND FORWARD OFF (DENGAN FIX MEMORY LEAK)
@bot.on(events.NewMessage(pattern=r'^/forward_off (\S+)'))
async def forward_off(event):
    name = event.pattern_match.group(1)
    if name not in akun_data:
        await event.reply("❌ Akun tidak ditemukan!")
        return
    
    # Cancel task-nya
    if name in forward_tasks and not forward_tasks[name].done():
        forward_tasks[name].cancel()
        del forward_tasks[name]
    
    akun_data[name]['forward_running'] = False
    save_account(name, akun_data[name])
    await event.reply(f"✅ Forward OFF untuk {name}")

# COMMAND CEK AKUN
@bot.on(events.NewMessage(pattern=r'^/cek_akun$'))
async def cek_akun(event):
    if not akun_data:
        await event.reply("📋 Belum ada akun yang terdaftar!")
        return
    
    text = "📊 **Daftar Akun:**\n\n"
    for name in akun_data:
        status_client = "✅ Online" if name in clients else "❌ Offline"
        status_spam = "🔴 Spam ON" if akun_data[name].get('spam_running', False) else "⚫ Spam OFF"
        status_forward = "🟡 Forward ON" if akun_data[name].get('forward_running', False) else "⚪ Forward OFF"
        
        text += f"**{name}**\n"
        text += f"  • {status_client}\n"
        text += f"  • {status_spam} | {status_forward}\n"
        text += f"  • 📝 Pesan: {len(akun_data[name]['pesan_list'])}\n"
        text += f"  • 👥 Grup: {len(akun_data[name]['groups'])}\n"
        text += f"  • 📡 Source: {len(akun_data[name]['forward_sources'])}\n"
        text += f"  • ⏱️ Delay: {akun_data[name].get('delay', 90)}s | Jitter: ±{akun_data[name].get('jitter', 20)}s\n\n"
    
    await event.reply(text)

# ============ MAIN ============
async def main():
    print("=" * 50)
    print("🤖 JINX SPAM BOT - Starting...")
    print(f"📁 Database location: {DB_FILE}")
    print(f"📊 Loaded accounts: {len(akun_data)}")
    print("=" * 50)
    
    await bot.start(bot_token=BOT_TOKEN)
    await set_bot_commands()
    logger.info("✅ Bot utama online!")
    
    await start_loops()
    
    # Jalankan memory cleaner tiap jam
    asyncio.create_task(memory_cleaner())
    
    print("✅ Bot is running! Press Ctrl+C to stop.")
    await bot.run_until_disconnected()

if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n🛑 Bot stopped by user")
        sys.exit(0)
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        sys.exit(1)
