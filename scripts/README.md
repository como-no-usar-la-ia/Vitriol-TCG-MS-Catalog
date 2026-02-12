# Catalog Service Scripts

Scripts for importing and managing card catalog data.

## Lairen TCG Card Scraper

### Overview

`scrape_metalairen.py` extracts card data from [metalairen.com.ar](https://metalairen.com.ar), a community site for Lairen TCG. The site embeds card data as JSON in the HTML via Next.js Server-Side Rendering, which this script extracts and normalizes.

### Prerequisites

```bash
cd microservices/catalog
source .venv/bin/activate

# Install dependencies (if not already installed)
pip install requests beautifulsoup4
```

### Usage

#### Basic Usage

```bash
# Run the scraper (saves to data/lairen_cards.json by default)
python scripts/scrape_metalairen.py

# Specify custom output file
python scripts/scrape_metalairen.py --output /path/to/output.json

# Enable verbose logging
python scripts/scrape_metalairen.py --verbose
```

#### Output Format

The script generates a JSON file with this structure:

```json
{
  "metadata": {
    "source": "metalairen.com.ar",
    "scraped_at": "2026-02-12T10:30:00",
    "card_count": 650,
    "version": "1.0.0"
  },
  "cards": [
    {
      "name": "AGUA EN EL DESIERTO",
      "set_code": "PACTO SECRETO",
      "collector_number": "001",
      "rarity": "common",
      "type_line": "Hechizo - RAPIDA",
      "oracle_text": "El jugador objetivo gana 5 vidas.",
      "mana_cost": "1",
      "cmc": 1.0,
      "attributes": {
        "original_type": "ACCION",
        "subtypes": ["RAPIDA"],
        "expansion": "PACTO SECRETO",
        "metalairen_id": 123,
        "id_lairen": "PS-001",
        "prohibited": false
      },
      "image_uri": "https://i.postimg.cc/...",
      "external_ids": {
        "metalairen": "123",
        "lairen": "PS-001",
        "slug": "agua-en-el-desierto"
      }
    }
  ]
}
```

### Field Mappings

#### Rarity

| MetaLairen | Normalized |
|------------|------------|
| BRONCE     | common     |
| PLATA      | uncommon   |
| ORO        | rare       |
| DIAMANTE   | mythic     |
| ESMERALDA  | legendary  |

#### Card Type

| MetaLairen | Normalized |
|------------|------------|
| UNIDAD     | Criatura   |
| ACCION     | Hechizo    |
| TESORO     | Artefacto  |
| MONUMENTO  | Encantamiento |

### Integration with Catalog Service

After scraping, you can import the cards into the catalog:

```bash
# 1. Run the scraper
python scripts/scrape_metalairen.py

# 2. The LairenAdapter will automatically load from data/lairen_cards.json
#    if it exists, falling back to the hardcoded 17 cards if not

# 3. Import into catalog
catalog-service import-catalog --game lairen
```

### Updating the Card Database

To refresh the card data:

```bash
# 1. Backup existing data (optional)
cp data/lairen_cards.json data/lairen_cards.backup.json

# 2. Run the scraper again
python scripts/scrape_metalairen.py

# 3. Re-import into catalog
catalog-service import-catalog --game lairen --force
```

### Troubleshooting

#### No cards found

If the script reports "No cards were scraped":

1. Check if metalairen.com.ar is accessible
2. The site structure may have changed (Next.js data location)
3. Run with `--verbose` to see detailed logs
4. Check the HTML structure manually

#### SSL/Network Errors

If you get SSL certificate errors (common with Fortinet):

```bash
# Option 1: Use a different network
# Option 2: Temporarily disable SSL verification (NOT RECOMMENDED for production)
# Modify the script to add: verify=False to requests.get()
```

#### Parsing Errors

If specific cards fail to parse, they'll be skipped with a warning. The script will continue processing other cards.

### Data Quality

The scraper:
- Handles missing fields gracefully (defaults to sensible values)
- Normalizes Spanish card names and text
- Extracts power/defense from card text when available
- Maps MetaLairen rarities and types to standardized values
- Preserves all original data in the `attributes` field

### Future Improvements

Potential enhancements:

1. **API Integration**: Contact Lairen developers for official API access
2. **Incremental Updates**: Only fetch cards that changed since last scrape
3. **Image Downloading**: Cache card images locally
4. **Multi-page Support**: Handle pagination if the site grows larger
5. **Set Information**: Extract detailed set metadata

### Legal & Ethical Considerations

- This script is for personal use and educational purposes
- Respect metalairen.com.ar's Terms of Service
- Consider contacting Lairen developers (correo-redactado@example.invalid) for official data access
- Rate limit your requests if running frequently
- Do not redistribute scraped data without permission

### Contact

For official Lairen TCG data or API access:
- Email: correo-redactado@example.invalid
- Website: https://lairentcg.com.ar
- Instagram: @lairentcg
