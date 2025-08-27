# News Scrapper

Scrape data berita hoax dan valid dari turnbackhoax.id, kompas.com dan antaranews.com.

## Setup

1. **Clone repo**

   ```bash
   git clone https://github.com/fallahibagaskara/news-scrapper.git
   cd news-scrapper
   ```

2. **Buat environment & install dependency**

   ```bash
   python -m venv .venv
   source .venv/bin/activate # Windows: .venv\Scripts\activate
   pip install -U pip
   pip install -r requirements.txt
   ```

3. **Jalankan app**
   ```bash
   python scrape_kompas.py
   python scrape_turnbackhoax.py
   ```
