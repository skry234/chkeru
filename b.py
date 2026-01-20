import asyncio
import aiohttp
import aiofiles
import time
import tempfile
import os
from typing import List, Tuple, Set
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes
from telegram.error import RetryAfter, TimedOut, NetworkError
import logging

logging.basicConfig(level=logging.ERROR)
logger = logging.getLogger(__name__)

BOT_TOKEN = "7996370874:AAGbbCg7ZAvKaH23ymvkvh72z92kGbZT9Xk"
GROUP_ID = -4729917080

MAX_CONCURRENT_LEVEL1 = 60
MAX_CONCURRENT_LEVEL2 = 40
SPEED_THRESHOLD = 3.0
BATCH_SIZE = 10000
UPDATE_INTERVAL = 180
SCAN_INTERVAL = 300  # 10 minutes between scans
SCAN_COUNT = 5  # Number of scans before level 2 testing

sources = [
    # India-specific proxy sources
    "https://api.proxyscrape.com/v2/?request=displayproxies&protocol=http&timeout=10000&country=IN",
    "https://api.proxyscrape.com/v2/?request=displayproxies&protocol=https&timeout=10000&country=IN",
    "https://www.proxy-list.download/api/v1/get?type=http&country=IN",
    "https://www.proxy-list.download/api/v1/get?type=https&country=IN",
    # Global sources that might contain Indian proxies
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
    "https://raw.githubusercontent.com/roosterkid/openproxylist/main/HTTPS_RAW.txt",
    "https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/http.txt",
    "https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/http.txt",
    "https://raw.githubusercontent.com/mmpx12/proxy-list/master/https.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
    "https://raw.githubusercontent.com/proxylist-to/proxy-list/main/http.txt",
    "https://raw.githubusercontent.com/yuceltoluyag/GoodProxy/main/raw.txt",
    "https://raw.githubusercontent.com/Anonym0usWork1221/Free-Proxies/main/proxy_files/http_proxies.txt",
    "https://raw.githubusercontent.com/opsxcq/proxy-list/master/list.txt",
    "https://api.openproxylist.xyz/http.txt",
    "https://api.proxyscrape.com/v2/?request=displayproxies",
    "https://api.proxyscrape.com/?request=displayproxies&proxytype=http",
    "https://api.proxyscrape.com/v2/?request=getproxies&protocol=http&timeout=10000&country=all&ssl=all&anonymity=all",
    "https://www.proxydocker.com/en/proxylist/download?email=noshare&country=all&city=all&port=all&type=all&anonymity=all&state=all&need=all",
    "https://proxyspace.pro/http.txt",
    "https://proxy-spider.com/api/proxies.example.txt",
    "https://proxyspace.pro/socks4.txt",
    "https://cdn.jsdelivr.net/gh/B4RC0DE-TM/proxy-list/SOCKS4.txt",
    "https://cdn.jsdelivr.net/gh/jetkai/proxy-list/online-proxies/txt/proxies-socks4.txt",
    "https://cdn.jsdelivr.net/gh/roosterkid/openproxylist/SOCKS4_RAW.txt",
    "https://cdn.jsdelivr.net/gh/prxchk/proxy-list/socks4.txt",
    "https://cdn.jsdelivr.net/gh/TheSpeedX/PROXY-List/socks4.txt",
    "https://proxyspace.pro/socks5.txt",
    "https://proxyhub.me/en/all-sock5-proxy-list.html",
    "https://cdn.jsdelivr.net/gh/prxchk/proxy-list/socks5.txt",
    "https://cdn.jsdelivr.net/gh/jetkai/proxy-list/online-proxies/txt/proxies-socks5.txt",
    "https://cdn.jsdelivr.net/gh/mmpx12/proxy-list/socks5.txt",
    "https://cdn.jsdelivr.net/gh/roosterkid/openproxylist/SOCKS5_RAW.txt",
    "https://cdn.jsdelivr.net/gh/TheSpeedX/PROXY-List/socks5.txt",
    "https://proxyhub.me/en/all-http-proxy-list.html",
    "https://www.proxy-list.download/api/v1/get?type=http",
    "https://cdn.jsdelivr.net/gh/aslisk/proxyhttps/https.txt",
    "https://cdn.jsdelivr.net/gh/clarketm/proxy-list/proxy-list-raw.txt",
    "https://cdn.jsdelivr.net/gh/hendrikbgr/Free-Proxy-Repo/proxy_list.txt",
    "https://cdn.jsdelivr.net/gh/prxchk/proxy-list/http.txt",
    "https://cdn.jsdelivr.net/gh/jetkai/proxy-list/online-proxies/txt/proxies-http.txt",
    "https://cdn.jsdelivr.net/gh/mmpx12/proxy-list/https.txt",
    "https://cdn.jsdelivr.net/gh/roosterkid/openproxylist/HTTPS_RAW.txt",
    "https://cdn.jsdelivr.net/gh/ShiftyTR/Proxy-List/https.txt",
    "https://cdn.jsdelivr.net/gh/sunny9577/proxy-scraper/proxies.txt"
]

class ProxyTester:
    def __init__(self):
        self.level1_test_url = "http://httpbin.org/ip"
        self.level2_test_urls = [
            "http://httpbin.org/ip",
            "http://api.ipify.org",
            "http://httpbin.org/user-agent",
            "http://httpbin.org/headers",
            "https://api.ipify.org",
            "https://httpbin.org/ip",
            "http://icanhazip.com",
            "https://checkip.amazonaws.com"
        ]
        self.geo_check_urls = [
            "http://ip-api.com/json/",
            "https://ipinfo.io/json/",
            "http://ipapi.co/json/"
        ]
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8'
        }

    def validate_proxy_format(self, proxy: str) -> bool:
        try:
            parts = proxy.strip().split(':')
            if len(parts) < 2:
                return False
            ip, port = parts[0], parts[1]
            ip_parts = ip.split('.')
            if len(ip_parts) != 4 or not all(0 <= int(p) <= 255 for p in ip_parts):
                return False
            if not 1 <= int(port) <= 65535:
                return False
            return True
        except:
            return False

    async def check_indian_ip(self, session, proxy_url: str) -> bool:
        """Check if the proxy IP is from India"""
        for geo_url in self.geo_check_urls:
            try:
                async with session.get(geo_url, proxy=proxy_url, ssl=False, timeout=5) as response:
                    if response.status == 200:
                        data = await response.json()
                        # Check various geo IP services
                        country = data.get('country', '') or data.get('country_code', '') or data.get('countryName', '')
                        if country and country.upper() in ['IN', 'IND', 'India']:
                            return True
            except:
                continue
        return False

    async def test_single_proxy_level1(self, proxy: str) -> bool:
        try:
            if not self.validate_proxy_format(proxy):
                return False

            proxy_url = f"http://{proxy}"
            timeout_obj = aiohttp.ClientTimeout(total=3, connect=2)
            connector = aiohttp.TCPConnector(limit=1, force_close=True)

            async with aiohttp.ClientSession(
                connector=connector,
                timeout=timeout_obj,
                headers=self.headers
            ) as session:
                async with session.get(self.level1_test_url, proxy=proxy_url, ssl=False) as response:
                    return response.status == 200
        except:
            return False

    async def test_single_proxy_level2(self, proxy: str) -> Tuple[bool, float, bool]:
        try:
            if not self.validate_proxy_format(proxy):
                return False, 999.9, False

            proxy_url = f"http://{proxy}"
            timeout_obj = aiohttp.ClientTimeout(total=8, connect=4)
            connector = aiohttp.TCPConnector(limit=1, force_close=True)

            successful_tests = 0
            response_times = []
            is_indian = False

            async with aiohttp.ClientSession(
                connector=connector,
                timeout=timeout_obj,
                headers=self.headers
            ) as session:
                # First check if it's Indian IP
                is_indian = await self.check_indian_ip(session, proxy_url)
                
                # Then perform speed tests
                for test_url in self.level2_test_urls:
                    try:
                        start_time = time.time()
                        async with session.get(test_url, proxy=proxy_url, ssl=False) as response:
                            if response.status == 200:
                                await response.text()
                                response_time = time.time() - start_time
                                response_times.append(response_time)
                                successful_tests += 1
                    except:
                        continue

            if successful_tests >= 6:
                avg_time = sum(response_times) / len(response_times)
                return avg_time <= SPEED_THRESHOLD, avg_time, is_indian
            return False, 999.9, is_indian
        except:
            return False, 999.9, False

class ProxyBot:
    def __init__(self, token: str, group_id: int):
        self.token = token
        self.group_id = group_id
        self.tester = ProxyTester()
        self.bot_instance = None
        self.is_scanning = False
        self.status_msg = None
        self.last_update_time = 0
        self.continuous_task = None
        self.level1_proxies: Set[str] = set()  # Store unique level1 proxies
        self.update_lock = asyncio.Lock()
        self.pending_update = None
        self.scan_counter = 0

    async def start(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if self.is_scanning:
            await update.message.reply_text("Scan already in progress")
            return

        self.is_scanning = True
        self.bot_instance = context.bot
        self.level1_proxies = set()
        self.scan_counter = 0
        
        # Send initial status message
        self.status_msg = await update.message.reply_text("Starting continuous proxy scanning with new logic...")
        
        # Start continuous scanning
        self.continuous_task = asyncio.create_task(self.continuous_scan(update))

    async def stop(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        self.is_scanning = False
        if self.continuous_task:
            self.continuous_task.cancel()
        await update.message.reply_text("Scan stopped successfully")

    async def ping(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        await update.message.reply_text("All System Running")

    async def continuous_scan(self, update: Update):
        """Run scanning continuously with new logic"""
        while self.is_scanning:
            try:
                await self.run_multiple_scans(update)
                
                if self.is_scanning:
                    # After completing level2, reset and start again immediately
                    self.level1_proxies = set()
                    self.scan_counter = 0
                    
            except Exception as e:
                logger.error(f"Continuous scan error: {e}")
                if self.is_scanning:
                    await self.update_status(f"Scan error: {str(e)}. Restarting in 1 minute.")
                    await asyncio.sleep(60)

    async def run_multiple_scans(self, update: Update):
        """Run multiple scans, collect level1 proxies, then do level2 testing"""
        
        # Run SCAN_COUNT number of scans with 10-minute intervals
        for scan_num in range(1, SCAN_COUNT + 1):
            if not self.is_scanning:
                break
                
            await self.update_status(f"Starting scan {scan_num}/{SCAN_COUNT}")
            
            # Run a single scan cycle and collect level1 proxies
            await self.run_single_scan(update, scan_num)
            
            # Wait 10 minutes before next scan (unless it's the last scan)
            if scan_num < SCAN_COUNT and self.is_scanning:
                await self.update_status(f"Scan {scan_num}/{SCAN_COUNT} completed. Waiting 10 minutes for next scan...")
                await asyncio.sleep(SCAN_INTERVAL)
        
        # After all scans, perform level2 testing
        if self.is_scanning and self.level1_proxies:
            await self.perform_level2_testing()

    async def run_single_scan(self, update: Update, scan_num: int):
        """Run a single scan cycle and store level1 working proxies"""
        await self.update_status(f"Scan {scan_num}: Scraping proxies from sources...")
        all_proxies = await self.scrape_proxies()
        
        if not all_proxies:
            await self.update_status(f"Scan {scan_num}: No proxies scraped")
            return

        batches = self.split_into_batches(all_proxies)
        await self.update_status(f"Scan {scan_num}: Scraped {len(all_proxies)} proxies\nSplit into {len(batches)} batches\nStarting level 1 testing...")
        
        # Process batches to get level1 working proxies
        batch_tasks = []
        for batch_num, batch_proxies in enumerate(batches, 1):
            if not self.is_scanning:
                break
            task = asyncio.create_task(self.process_batch_level1(batch_proxies, batch_num, len(batches), scan_num))
            batch_tasks.append(task)

        # Wait for all batches to complete
        if batch_tasks:
            batch_results = await asyncio.gather(*batch_tasks)
            
            # Add all level1 working proxies to our set (automatically removes duplicates)
            for working_proxies in batch_results:
                self.level1_proxies.update(working_proxies)
            
            await self.update_status(f"Scan {scan_num} completed. Total unique level1 proxies: {len(self.level1_proxies)}")

    async def process_batch_level1(self, proxies: List[str], batch_num: int, total_batches: int, scan_num: int) -> List[str]:
        """Process batch for level1 testing only"""
        working_proxies = await self.test_level1_with_updates(proxies, batch_num, total_batches, scan_num)
        return working_proxies

    async def test_level1_with_updates(self, proxies: List[str], batch_num: int, total_batches: int, scan_num: int) -> List[str]:
        working_proxies = []
        tested_count = 0
        total_proxies = len(proxies)
        
        semaphore = asyncio.Semaphore(MAX_CONCURRENT_LEVEL1)

        async def test_proxy(proxy: str):
            nonlocal tested_count
            async with semaphore:
                if await self.tester.test_single_proxy_level1(proxy):
                    working_proxies.append(proxy)
                tested_count += 1
                
                current_time = time.time()
                if current_time - self.last_update_time >= UPDATE_INTERVAL:
                    self.pending_update = (scan_num, batch_num, total_batches, tested_count, total_proxies, len(working_proxies))

        # Start background task to handle updates
        update_task = asyncio.create_task(self.periodic_status_updater())
        
        await asyncio.gather(*(test_proxy(proxy) for proxy in proxies))
        
        # Cancel update task
        update_task.cancel()
        try:
            await update_task
        except asyncio.CancelledError:
            pass
        
        return working_proxies

    async def perform_level2_testing(self):
        """Perform level2 testing on all collected level1 proxies"""
        if not self.level1_proxies:
            await self.update_status("No level1 proxies to test")
            return

        # Convert set to list for processing
        unique_proxies = list(self.level1_proxies)
        
        await self.update_status(f"Starting level2 testing on {len(unique_proxies)} unique proxies...")
        
        try:
            # Perform level2 testing
            level2_results = await self.test_level2(unique_proxies)
            
            # Check if we have results
            if not level2_results:
                await self.update_status("Level 2 testing completed but no working proxies found")
                return
            
            # Separate Indian and other proxies
            indian_proxies = []
            other_proxies = []
            
            for result in level2_results:
                if len(result) == 3:
                    proxy, speed, is_indian = result
                    if is_indian:
                        indian_proxies.append(proxy)
                    else:
                        other_proxies.append(proxy)
            
            # Send results
            await self.send_final_results(indian_proxies, other_proxies)
            
        except Exception as e:
            logger.error(f"Level2 testing error: {e}")
            await self.update_status(f"Level2 testing error: {str(e)}")

    async def periodic_status_updater(self):
        """Background task to handle status updates with proper rate limiting"""
        while True:
            try:
                await asyncio.sleep(UPDATE_INTERVAL)
                
                if self.pending_update:
                    scan_num, batch_num, total_batches, tested, total, working = self.pending_update
                    await self.update_batch_progress(scan_num, batch_num, total_batches, tested, total, working)
                    self.pending_update = None
                    self.last_update_time = time.time()
                    
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Status updater error: {e}")

    async def update_status(self, message: str):
        """Update the single status message with retry logic and rate limit handling"""
        async with self.update_lock:
            max_retries = 3
            retry_count = 0
            
            while retry_count < max_retries:
                try:
                    if self.status_msg:
                        await self.status_msg.edit_text(message)
                    else:
                        self.status_msg = await self.bot_instance.send_message(chat_id=self.group_id, text=message)
                    return  # Success, exit
                    
                except RetryAfter as e:
                    # Telegram rate limit hit, wait and retry
                    wait_time = e.retry_after + 1
                    logger.warning(f"Rate limited, waiting {wait_time}s")
                    await asyncio.sleep(wait_time)
                    retry_count += 1
                    
                except TimedOut:
                    # Timeout error, wait and retry
                    logger.warning(f"Update timed out, retry {retry_count + 1}/{max_retries}")
                    await asyncio.sleep(5)
                    retry_count += 1
                    
                except NetworkError as e:
                    # Network error, wait and retry
                    logger.warning(f"Network error: {e}, retry {retry_count + 1}/{max_retries}")
                    await asyncio.sleep(5)
                    retry_count += 1
                    
                except Exception as e:
                    logger.error(f"Status update error: {e}")
                    break  # Unknown error, give up

    async def update_batch_progress(self, scan_num: int, batch_num: int, total_batches: int, tested: int, total: int, working: int):
        progress = f"Scan {scan_num}/{SCAN_COUNT}\nBatch {batch_num}/{total_batches}\nLevel 1: {tested}/{total} tested\nWorking: {working} found\nTotal Unique: {len(self.level1_proxies)}"
        await self.update_status(progress)

    def split_into_batches(self, proxies: List[str]) -> List[List[str]]:
        batches = []
        for i in range(0, len(proxies), BATCH_SIZE):
            batches.append(proxies[i:i + BATCH_SIZE])
        return batches

    async def scrape_proxies(self) -> List[str]:
        all_proxies = set()
        
        async def fetch_proxies(session, url):
            try:
                async with session.get(url, timeout=20, ssl=False) as response:
                    if response.status == 200:
                        data = await response.text()
                        proxies = [proxy.strip() for proxy in data.strip().split("\n") if proxy.strip()]
                        all_proxies.update(proxies)
            except Exception as e:
                # Skip logging errors for specific URLs to avoid spam
                if "proxyscan.io" not in url:
                    logger.error(f"Error fetching {url}: {e}")

        async with aiohttp.ClientSession() as session:
            tasks = [fetch_proxies(session, url) for url in sources]
            await asyncio.gather(*tasks)
        
        return [proxy for proxy in all_proxies if self.tester.validate_proxy_format(proxy)]

    async def test_level2(self, proxies: List[str]) -> List[Tuple[str, float, bool]]:
        working_proxies = []
        semaphore = asyncio.Semaphore(MAX_CONCURRENT_LEVEL2)

        async def test_proxy(proxy: str):
            async with semaphore:
                success, response_time, is_indian = await self.tester.test_single_proxy_level2(proxy)
                if success:
                    working_proxies.append((proxy, response_time, is_indian))

        await asyncio.gather(*(test_proxy(proxy) for proxy in proxies))
        return working_proxies

    async def send_final_results(self, indian_proxies: List[str], other_proxies: List[str]):
        """Send all proxies in two separate files"""
        timestamp = int(time.time())
        
        # Create Indian proxies file
        if indian_proxies:
            indian_content = "\n".join(indian_proxies)
            with tempfile.NamedTemporaryFile(mode='w', delete=False, suffix='.txt', encoding='utf-8') as f:
                f.write(indian_content)
                indian_file = f.name

            try:
                with open(indian_file, 'rb') as f:
                    await self.bot_instance.send_document(
                        chat_id=self.group_id,
                        document=f,
                        filename=f"indian_proxies_{timestamp}.txt",
                        caption=f"Indian Proxies: {len(indian_proxies)}"
                    )
            except Exception as e:
                logger.error(f"Error sending Indian proxies file: {e}")
            finally:
                if os.path.exists(indian_file):
                    os.unlink(indian_file)
        
        # Create other countries proxies file
        if other_proxies:
            other_content = "\n".join(other_proxies)
            with tempfile.NamedTemporaryFile(mode='w', delete=False, suffix='.txt', encoding='utf-8') as f:
                f.write(other_content)
                other_file = f.name

            try:
                with open(other_file, 'rb') as f:
                    await self.bot_instance.send_document(
                        chat_id=self.group_id,
                        document=f,
                        filename=f"other_proxies_{timestamp}.txt",
                        caption=f"Other Countries Proxies: {len(other_proxies)}"
                    )
            except Exception as e:
                logger.error(f"Error sending other proxies file: {e}")
            finally:
                if os.path.exists(other_file):
                    os.unlink(other_file)
        
        await self.update_status(f"Level 2 testing completed!\nIndian proxies: {len(indian_proxies)}\nOther countries: {len(other_proxies)}")

def main():
    bot = ProxyBot(BOT_TOKEN, GROUP_ID)
    application = Application.builder().token(BOT_TOKEN).build()

    application.add_handler(CommandHandler("start", bot.start))
    application.add_handler(CommandHandler("stop", bot.stop))
    application.add_handler(CommandHandler("ping", bot.ping))

    print("Started..")
    print("L1 - 60, L2 - 40")

    try:
        application.run_polling(drop_pending_updates=True)
    except Exception as e:
        print(f"Bot error: {e}")

if __name__ == "__main__":
    main()