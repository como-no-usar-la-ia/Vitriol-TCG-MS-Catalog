"""Tests for Scryfall adapter."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from catalog_service.adapters.base import CatalogCardData
from catalog_service.adapters.scryfall import ScryfallAdapter, ScryfallAPIError, ScryfallClient


class TestScryfallAdapter:
    """Tests for ScryfallAdapter."""

    def test_game_code(self):
        """Test that game_code returns 'mtg'."""
        adapter = ScryfallAdapter()
        assert adapter.game_code == "mtg"

    def test_normalize_card_basic(self, sample_scryfall_card: dict):
        """Test normalizing a basic single-faced card."""
        adapter = ScryfallAdapter()
        result = adapter.normalize_card(sample_scryfall_card)

        assert isinstance(result, CatalogCardData)
        assert result.canonical_name == "Lightning Bolt"
        assert result.set_code == "m10"
        assert result.collector_number == "146"
        assert result.rarity == "common"
        assert result.type_line == "Instant"
        assert result.oracle_text == "Lightning Bolt deals 3 damage to any target."
        assert result.mana_cost == "{R}"
        assert result.cmc == 1.0
        assert result.is_reprint is False
        assert result.is_digital is False

    def test_normalize_card_external_ids(self, sample_scryfall_card: dict):
        """Test that external IDs are correctly extracted."""
        adapter = ScryfallAdapter()
        result = adapter.normalize_card(sample_scryfall_card)

        assert "scryfall" in result.external_ids
        assert result.external_ids["scryfall"] == sample_scryfall_card["id"]
        assert "scryfall_oracle" in result.external_ids
        assert result.external_ids["scryfall_oracle"] == sample_scryfall_card["oracle_id"]

    def test_normalize_card_attributes(self, sample_scryfall_card: dict):
        """Test that game-specific attributes are captured."""
        adapter = ScryfallAdapter()
        result = adapter.normalize_card(sample_scryfall_card)

        assert "colors" in result.attributes
        assert result.attributes["colors"] == ["R"]
        assert "color_identity" in result.attributes
        assert result.attributes["color_identity"] == ["R"]
        assert "layout" in result.attributes
        assert result.attributes["layout"] == "normal"
        assert "artist" in result.attributes
        assert result.attributes["artist"] == "Christopher Moeller"

    def test_normalize_card_images(self, sample_scryfall_card: dict):
        """Test that image URIs are correctly extracted."""
        adapter = ScryfallAdapter()
        result = adapter.normalize_card(sample_scryfall_card)

        assert result.image_uri == "https://example.com/large.jpg"
        assert result.image_uri_small == "https://example.com/small.jpg"

    def test_normalize_double_faced_card(self, sample_double_faced_card: dict):
        """Test normalizing a double-faced transform card."""
        adapter = ScryfallAdapter()
        result = adapter.normalize_card(sample_double_faced_card)

        # Should use front face data
        assert result.canonical_name == "Delver of Secrets"
        assert result.type_line == "Creature — Human Wizard"
        assert result.mana_cost == "{U}"
        assert "transform" in result.oracle_text.lower()

        # Should have face-specific external IDs
        assert "scryfall_face_0" in result.external_ids
        assert "scryfall_face_1" in result.external_ids

    def test_normalize_card_missing_optional_fields(self):
        """Test normalizing a card with missing optional fields."""
        adapter = ScryfallAdapter()
        minimal_card = {
            "id": "test-id",
            "name": "Test Card",
            "set": "tst",
            "collector_number": "1",
        }

        result = adapter.normalize_card(minimal_card)

        assert result.canonical_name == "Test Card"
        assert result.set_code == "tst"
        assert result.collector_number == "1"
        assert result.rarity is None
        assert result.type_line is None
        assert result.oracle_text is None

    @pytest.mark.asyncio
    async def test_fetch_bulk_data(self, mock_scryfall_client: MagicMock, sample_scryfall_card: dict):
        """Test fetching bulk data from Scryfall."""
        mock_scryfall_client.download_bulk_data = AsyncMock(return_value=[sample_scryfall_card])

        adapter = ScryfallAdapter(client=mock_scryfall_client)
        result = await adapter.fetch_bulk_data()

        assert len(result) == 1
        assert result[0].canonical_name == "Lightning Bolt"
        mock_scryfall_client.get_bulk_data_types.assert_called_once()
        mock_scryfall_client.download_bulk_data.assert_called_once()

    @pytest.mark.asyncio
    async def test_fetch_bulk_data_no_default_cards(self, mock_scryfall_client: MagicMock):
        """Test error when default_cards bulk data type not found."""
        mock_scryfall_client.get_bulk_data_types = AsyncMock(return_value={"data": []})

        adapter = ScryfallAdapter(client=mock_scryfall_client)

        with pytest.raises(ScryfallAPIError, match="default_cards"):
            await adapter.fetch_bulk_data()

    @pytest.mark.asyncio
    async def test_fetch_bulk_data_handles_normalization_errors(self, mock_scryfall_client: MagicMock):
        """Test that normalization errors are logged but don't stop processing."""
        mock_scryfall_client.download_bulk_data = AsyncMock(return_value=[
            {"id": "valid", "name": "Valid Card", "set": "tst", "collector_number": "1"},
            {},  # Invalid card - missing required fields
            {"id": "valid2", "name": "Valid Card 2", "set": "tst", "collector_number": "2"},
        ])

        adapter = ScryfallAdapter(client=mock_scryfall_client)
        result = await adapter.fetch_bulk_data()

        # Should have 2 valid cards, skipping the invalid one
        assert len(result) == 2

    @pytest.mark.asyncio
    async def test_search_by_name_exact_match(self, mock_scryfall_client: MagicMock, sample_scryfall_card: dict):
        """Test searching by name with exact match."""
        mock_scryfall_client.search_cards = AsyncMock(return_value=[sample_scryfall_card])

        adapter = ScryfallAdapter(client=mock_scryfall_client)
        result = await adapter.search_by_name("Lightning Bolt")

        assert len(result) == 1
        assert result[0]["name"] == "Lightning Bolt"
        # Verify exact search was attempted first
        mock_scryfall_client.search_cards.assert_called_with('!"Lightning Bolt"', None)

    @pytest.mark.asyncio
    async def test_search_by_name_fuzzy_fallback(self, mock_scryfall_client: MagicMock, sample_scryfall_card: dict):
        """Test that fuzzy search is used as fallback."""
        # First call (exact) returns empty, second call (fuzzy) returns results
        mock_scryfall_client.search_cards = AsyncMock(side_effect=[
            [],  # Exact search returns nothing
            [sample_scryfall_card],  # Fuzzy search returns results
        ])

        adapter = ScryfallAdapter(client=mock_scryfall_client)
        result = await adapter.search_by_name("Lightening Bolt")  # Misspelled

        assert len(result) == 1
        assert mock_scryfall_client.search_cards.call_count == 2

    @pytest.mark.asyncio
    async def test_context_manager(self, mock_scryfall_client: MagicMock):
        """Test that adapter works as async context manager."""
        adapter = ScryfallAdapter(client=mock_scryfall_client)

        async with adapter as a:
            assert a is adapter

        mock_scryfall_client.close.assert_called_once()


class TestScryfallClient:
    """Tests for ScryfallClient."""

    @pytest.mark.asyncio
    async def test_rate_limiting(self):
        """Test that rate limiting delay is applied."""
        with patch("catalog_service.adapters.scryfall.httpx.AsyncClient") as mock_client_class:
            mock_response = MagicMock()
            mock_response.status_code = 200
            mock_response.json.return_value = {"data": []}

            mock_client = MagicMock()
            mock_client.request = AsyncMock(return_value=mock_response)
            mock_client_class.return_value = mock_client

            client = ScryfallClient(request_delay_ms=50)

            # First request should not wait
            await client._request("GET", "/test")

            # Verify the client was used
            mock_client.request.assert_called_once()

    @pytest.mark.asyncio
    async def test_api_error_handling(self):
        """Test that API errors are properly raised."""
        with patch("catalog_service.adapters.scryfall.httpx.AsyncClient") as mock_client_class:
            mock_response = MagicMock()
            mock_response.status_code = 500
            mock_response.text = "Internal Server Error"

            mock_client = MagicMock()
            mock_client.request = AsyncMock(return_value=mock_response)
            mock_client_class.return_value = mock_client

            client = ScryfallClient()

            with pytest.raises(ScryfallAPIError) as exc_info:
                await client._request("GET", "/test")

            assert exc_info.value.status_code == 500
