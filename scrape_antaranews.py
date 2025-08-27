import requests
from bs4 import BeautifulSoup
import pandas as pd
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
import random
from urllib3.util.retry import Retry
from requests.adapters import HTTPAdapter
from tqdm import tqdm
import logging
import re
from datetime import datetime, timedelta
import csv

MAX_PAGES = 1000
MAX_WORKERS = 10
DELAY_RANGE = (3, 5) 
REQUEST_TIMEOUT = (10, 20)
MAX_RETRIES = 5
BASE_URL = "https://www.antaranews.com/tag/fakta"

logging.basicConfig(
    filename='antaranews_scraper_errors.log',
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

def get_random_delay():
    return random.uniform(*DELAY_RANGE)

def create_session():
    session = requests.Session()

    retry_strategy = Retry(
        total=MAX_RETRIES,
        backoff_factor=1.0,
        status_forcelist=[408, 429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True
    )
    
    adapter = HTTPAdapter(
        max_retries=retry_strategy, 
        pool_connections=20,
        pool_maxsize=20
    )
    
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    
    user_agents = [
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/92.0.4515.107 Safari/537.36',
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:90.0) Gecko/20100101 Firefox/90.0',
        'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/92.0.4515.107 Safari/537.36'
    ]
    
    session.headers.update({
        'User-Agent': random.choice(user_agents),
        'Accept-Language': 'en-US,en;q=0.9',
        'Referer': 'https://www.antaranews.com/',
    })

    return session

def format_timestamp(date_str):
    try:
        date_str = date_str.strip()
        
        if "lalu" in date_str.lower():
            now = datetime.now()
            return now.strftime("%-d %B %Y, %H:%M WIB")
        
        if "kemarin" in date_str.lower():
            yesterday = datetime.now() - timedelta(days=1)
            time_part = date_str.split()[-1]
            return f"{yesterday.day} {yesterday.strftime('%B')} {yesterday.year}, {time_part} WIB"
        
        if re.match(r'\d{1,2} \w+ \d{4}', date_str):
            parts = date_str.split()
            day = parts[0]
            month_name = parts[1]
            year = parts[2]
            
            month_names = {
                'Januari': 'Januari', 'Februari': 'Februari', 'Maret': 'Maret', 
                'April': 'April', 'Mei': 'Mei', 'Juni': 'Juni', 
                'Juli': 'Juli', 'Agustus': 'Agustus', 'September': 'September', 
                'Oktober': 'Oktober', 'November': 'November', 'Desember': 'Desember'
            }
            
            formatted_month = month_names.get(month_name, month_name)
            return f"{int(day)} {formatted_month} {year}, 00:00 WIB"
        
        if re.match(r'\d{1,2} \w+ \d{4}, \d{1,2}:\d{2}', date_str):
            parts = date_str.split(', ')
            date_part = parts[0]
            time_part = parts[1] if len(parts) > 1 else "00:00"
            
            date_parts = date_part.split()
            day = date_parts[0]
            month_name = date_parts[1]
            year = date_parts[2]
            
            month_names = {
                'Januari': 'Januari', 'Februari': 'Februari', 'Maret': 'Maret', 
                'April': 'April', 'Mei': 'Mei', 'Juni': 'Juni', 
                'Juli': 'Juli', 'Agustus': 'Agustus', 'September': 'September', 
                'Oktober': 'Oktober', 'November': 'November', 'Desember': 'Desember'
            }
            
            formatted_month = month_names.get(month_name, month_name)
            return f"{int(day)} {formatted_month} {year}, {time_part} WIB"
        
        if re.match(r'\d{1,2} \w+ \d{4}, \d{1,2}:\d{2} WIB', date_str):
            return date_str
        
        return date_str
        
    except Exception as e:
        logging.error(f"Error formatting timestamp '{date_str}': {str(e)}")
        return date_str
    
def scrape_article(url, session):
    try:
        time.sleep(get_random_delay())
        response = session.get(url, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()

        soup = BeautifulSoup(response.text, 'html.parser')

        content_div = soup.find('div', class_='post-content')
        full_text = []
        
        if content_div:
            for element in content_div(['script', 'style', 'figure', 'img', 'nav', 'footer',
                                     'aside', 'form', 'iframe', 'ins', 'span.baca-juga']):
                element.decompose()
            
            text_content = content_div.get_text(separator='\n', strip=True)
            lines = [line.strip() for line in text_content.split('\n') if line.strip()]
            full_text = '\n'.join(lines)
        
        date = "N/A"
        date_selectors = [
            '.wrap__article-detail-info .text-secondary',
            '.card__post__author-info .text-dark',
            'li.list-inline-item span.text-secondary'
        ]
        
        for selector in date_selectors:
            date_tag = soup.select_one(selector)
            if date_tag:
                date_text = date_tag.get_text(strip=True)
                if any(time_indicator in date_text for time_indicator in ['WIB', 'WITA', 'WIT', 'laju', 'Kemarin']):
                    date = date_text
                    break
        
        author = "N/A"
        author_footer = soup.select_one('p.text-muted.mt-2.small')
        if author_footer:
            author_text = author_footer.get_text(strip=True)
            if "Pewarta:" in author_text:
                author = author_text.split("Pewarta:")[1].split("Editor:")[0].strip()
            elif "Reporter:" in author_text:
                author = author_text.split("Reporter:")[1].split("Editor:")[0].strip()
            elif "Penulis:" in author_text:
                author = author_text.split("Penulis:")[1].split("Editor:")[0].strip()
        
        tags = []
        tag_container = soup.find('div', class_='blog-tags')
        if tag_container:
            tags = [a.get_text(strip=True) for a in tag_container.find_all('a')]
        
        if not tags:
            tag_containers = soup.find_all(['div', 'ul'], class_=lambda x: x and 'tag' in str(x).lower())
            for container in tag_containers:
                tags = [a.get_text(strip=True) for a in container.find_all('a')]
                if tags:
                    break

        return {
            'full_text': full_text,
            'date': date,
            'author': author,
            'tags': tags,
            'error': None
        }

    except Exception as e:
        error_msg = f"Error processing {url}: {str(e)}"
        logging.error(error_msg)
        return {
            'full_text': "N/A",
            'date': "N/A",
            'author': "N/A",
            'tags': [],
            'error': error_msg
        }
    
def scrape_page(page_num, session):
    try:
        time.sleep(get_random_delay())
        url = f"{BASE_URL}/{page_num}" if page_num > 1 else BASE_URL
        logging.info(f"Scraping page: {url}")
        
        response = session.get(url, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
            
        soup = BeautifulSoup(response.text, 'html.parser')
        
        articles = soup.find_all('div', class_='card__post')
        
        if not articles:
            articles = soup.find_all('article')
            if not articles:
                articles = soup.select('.article-list .item')
        
        page_data = []
        article_urls = []
        
        for article in articles:
            try:
                link_tag = article.find('a', href=True)
                if not link_tag:
                    continue
                    
                article_url = link_tag['href']
                if not article_url.startswith('http'):
                    article_url = f"https://www.antaranews.com{article_url}"
                
                title = "N/A"
                
                title_selectors = [
                {'type': 'find', 'selector': 'h2', 'class': 'h5'},
                {'type': 'find', 'selector': 'h3', 'class': 'title-card'},
                {'type': 'find', 'selector': 'a', 'class': 'content-link'},
                {'type': 'select_one', 'selector': 'h3.title-card a.content-link'},
            ]
        
                for attempt in title_selectors:
                    try:
                        if attempt['type'] == 'find' and 'class' in attempt:
                            tag = article.find(attempt['selector'], class_=attempt['class'])
                            if tag:
                                title = tag.get_text(strip=True)
                                break
                        elif attempt['type'] == 'select_one':
                            tag = article.select_one(attempt['selector'])
                            if tag:
                                title = tag.get_text(strip=True)
                                break
                    except Exception as e:
                        continue

                if not title or len(title.strip()) < 5 or title == "N/A":
                    continue
                
                date = "N/A"
                date_tag = article.find('span', class_='text-dark')
                if date_tag:
                    date = date_tag.get_text(strip=True)
                else:
                    date_selectors = ['.date', '.timestamp', '.post-date', 'time']
                    for selector in date_selectors:
                        date_elem = article.select_one(selector)
                        if date_elem:
                            date = date_elem.get_text(strip=True)
                            break
                
                formatted_date = format_timestamp(date)

                article_urls.append(article_url)
                
                page_data.append({
                    'Title': title,
                    'Timestamp': formatted_date,
                    'FullText': None,
                    'Tags': None,
                    'Author': None,
                    'Url': article_url,
                })
                
            except Exception as e:
                error_msg = f"Error processing article on page {page_num}: {str(e)}"
                logging.error(error_msg)
                continue
                
        return page_data, article_urls
        
    except Exception as e:
        error_msg = f"Error scraping page {page_num}: {str(e)}"
        logging.error(error_msg)
        return [], []

def main():
    print(f"🚀 Memulai scraping {MAX_PAGES} halaman dari AntaraNews Tag Fakta...")
    logging.info(f"Memulai scraping {MAX_PAGES} halaman AntaraNews Tag Fakta")
    
    all_data = []
    session = create_session()
    
    try:
        test_resp = session.get(BASE_URL, timeout=REQUEST_TIMEOUT)
        test_resp.raise_for_status()
    except Exception as e:
        print(f"❌ Gagal mengakses AntaraNews: {str(e)}")
        print("Coba lagi nanti atau periksa apakah Anda terkena blokir")
        return
    
    print("\n🔍 Mengumpulkan URL artikel...")
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(scrape_page, page_num, session): page_num 
                  for page_num in range(1, MAX_PAGES + 1)}
        
        for future in tqdm(as_completed(futures), total=len(futures), desc="Halaman"):
            page_num = futures[future]
            try:
                page_data, _ = future.result()
                if page_data:
                    all_data.extend(page_data)
                    logging.info(f"Page {page_num}: Found {len(page_data)} articles")
                else:
                    logging.warning(f"Page {page_num}: No articles found")
            except Exception as e:
                logging.error(f"Critical error on page {page_num}: {str(e)}")
    
    if not all_data:
        print("❌ Tidak ada artikel yang berhasil dikumpulkan. Periksa log untuk detail.")
        return
    
    print(f"✅ Total URL terkumpul: {len(all_data)}")
    
    print("\n📖 Mengambil konten artikel...")
    url_to_index = {article['Url']: idx for idx, article in enumerate(all_data)}
    
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(scrape_article, article['Url'], session): article['Url'] 
                 for article in all_data}
        
        for future in tqdm(as_completed(futures), total=len(futures), desc="Artikel"):
            url = futures[future]
            try:
                result = future.result()
                idx = url_to_index[url]
                all_data[idx]['FullText'] = result['full_text']
                all_data[idx]['Author'] = result['author']
                all_data[idx]['Tags'] = ', '.join(result['tags']) if result['tags'] else None
                if all_data[idx]['Timestamp'] == "N/A":
                    all_data[idx]['Timestamp'] = result['date']
            except Exception as e:
                logging.error(f"Error processing result for {url}: {str(e)}")
    
    filtered_data = [
        article for article in all_data 
        if (article['Title'] and article['Title'] != "N/A" and 
            article['FullText'] and article['FullText'] != "N/A")
    ]
    
    if not filtered_data:
        print("❌ Tidak ada artikel yang memenuhi kriteria setelah filtering.")
        return
    
    df = pd.DataFrame(filtered_data)
    
    xlsx_output = "antaranews_fakta_data.xlsx"
    df.to_excel(xlsx_output, index=False)
    print(f"Disimpan (XLSX): {xlsx_output} ({len(df)} data)")
    
    csv_output = "antaranews_fakta_data.csv"
    df.to_csv(csv_output, index=False, encoding='utf-8-sig', quoting=csv.QUOTE_ALL)
    print(f"Disimpan (CSV): {csv_output} ({len(df)} data)")
    
    error_urls = [article['Url'] for article in all_data if article['FullText'] == "N/A"]
    if error_urls:
        with open('error_urls_antaranews.txt', 'w') as f:
            f.write('\n'.join(error_urls))
        print(f"\n⚠️ {len(error_urls)} artikel gagal. URL tersimpan di error_urls_antaranews.txt")
    
    print("\n🎉 Selesai! Semua data berita telah disimpan.")

if __name__ == "__main__":
    main()