from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta

import homeassistant.helpers.config_validation as cv
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.storage import Store
from homeassistant.helpers.template import Template
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from homeassistant.util import dt
from jinja2 import pass_context

from .api_client import API_TOTAL_BUDGET, EntsoeAuthError, EntsoeClient, describe_error
from .const import AREA_INFO, CALCULATION_MODE, DEFAULT_MODIFYER, DOMAIN, ENERGY_SCALES
from .utils import get_interval_minutes, bucket_time

# depending on timezone les than 24 hours could be returned.
MIN_HOURS = 20

# While prices we need are missing, poll this often instead of once a period.
RETRY_INTERVAL = timedelta(minutes=10)

# The last raw prices are kept across restarts, one file per config entry.
STORAGE_VERSION = 1


def storage_key(entry_id: str) -> str:
    return f"{DOMAIN}.{entry_id}"


# This class contains actually two main tasks
# 1. ENTSO: Refresh data from ENTSO on interval basis triggered by HASS every 60 minutes
# 2. ANALYSIS:  Implement some analysis on this data, like min(), max(), avg(), perc(). Updated analysis is triggered by an explicit call from a sensor
class EntsoeCoordinator(DataUpdateCoordinator):
    """Get the latest data and update the states."""

    def __init__(
            self,
            hass: HomeAssistant,
            config_entry: ConfigEntry | None,
            api_key,
            area,
            period,
            energy_scale,
            modifyer,
            calculation_mode=CALCULATION_MODE["default"],
            VAT=0,
    ) -> None:
        """Initialize the data object."""
        self.hass = hass
        self.api_key = api_key
        self.modifyer = modifyer
        self.period = period
        self.period_minutes = get_interval_minutes(period)
        self.area = AREA_INFO[area]["code"]
        self.energy_scale = energy_scale
        self.calculation_mode = calculation_mode
        self.vat = VAT
        self.calculator_last_sync = None
        self.filtered_hourprices = []
        self.lock = asyncio.Lock()
        self._last_cleanup_date = None
        # Prices as ENTSO-e sent them, before the modifier template; saved so
        # a restart during an API outage still has today's prices.
        self._raw_prices: dict = {}
        self._store = (
            Store(hass, STORAGE_VERSION, storage_key(config_entry.entry_id))
            if config_entry is not None
            else None
        )

        # Check incase the sensor was setup using config flow.
        # This blow up if the template isnt valid.
        if not isinstance(self.modifyer, Template):
            if self.modifyer in (None, ""):
                self.modifyer = DEFAULT_MODIFYER
            self.modifyer = cv.template(self.modifyer)
        # check for yaml setup.
        else:
            if self.modifyer.template in ("", None):
                self.modifyer = cv.template(DEFAULT_MODIFYER)

        logger = logging.getLogger(__name__)
        self._normal_interval = timedelta(minutes=self.period_minutes)
        self._retry_interval = min(RETRY_INTERVAL, self._normal_interval)
        super().__init__(
            hass,
            logger,
            config_entry=config_entry,
            name="ENTSO-e coordinator",
            update_interval=self._normal_interval,
        )

    # ENTSO: recalculate the price using the given template
    def calc_price(self, value, fake_dt=None, no_template=False) -> float:
        """Calculate price based on the users settings."""
        # Used to inject the current hour.
        # so template can be simplified using now
        if no_template:
            price = round(value / ENERGY_SCALES[self.energy_scale], 5)
            return price

        price = value / ENERGY_SCALES[self.energy_scale]
        if fake_dt is not None:

            def faker():
                def inner(*args, **kwargs):
                    return fake_dt

                return pass_context(inner)

            template_value = self.modifyer.async_render(
                now=faker(), current_price=price
            )
        else:
            template_value = self.modifyer.async_render(current_price=price)

        try:
            price = round(float(template_value) * (1 + self.vat), 5)
        except (ValueError, TypeError) as exc:
            self.logger.error(
                f"Failed to convert template result '{template_value}' to float. "
                f"Please check your price modifier template. Error: {exc}"
            )
            raise

        return price

    # ENTSO: recalculate the price for each price
    def parse_hourprices(self, hourprices):
        return {hour: self.calc_price(value=price, fake_dt=hour) for hour, price in hourprices.items()}

    # ENTSO: Triggered by HA to refresh the data (interval = 60 minutes)
    async def _async_update_data(self) -> dict:
        """Get the latest data from ENTSO-e"""
        self.logger.debug("ENTSO-e DataUpdateCoordinator data update")
        self.logger.debug(self.area)

        now = dt.now()
        today = now.replace(hour=0, minute=0, second=0, microsecond=0)
        if self.check_update_needed(now) is False:
            self.logger.debug("Skipping api fetch. All data is already available")
            self._set_retry_interval(False)
            return self.data

        yesterday = today - timedelta(days=1)
        tomorrow_evening = yesterday + timedelta(hours=71)

        self.logger.debug(f"fetching prices for start date: {yesterday} to end date: {tomorrow_evening}")
        try:
            data = await self.fetch_prices(yesterday, tomorrow_evening)
        except UpdateFailed:
            self._set_retry_interval(True)
            raise
        self.logger.debug(f"received data = {data}")

        if data is not None:
            if data is self.data:
                # Degraded mode returned cached data; don't re-parse already-processed prices
                self.logger.debug("Using cached data from degraded mode")
                self._set_retry_interval(True)
                return data
            parsed_data = self.parse_hourprices(data)
            self.logger.debug(
                f"received pricing data from entso-e for {len(data)} hours"
            )
            self.data = parsed_data
            self._raw_prices = data
            await self._async_save_prices()
            # Still incomplete (tomorrow not published yet): look again soon.
            self._set_retry_interval(self.check_update_needed(now))
            return parsed_data

        # Return existing data if available, otherwise empty dict
        self._set_retry_interval(True)
        return self.data if self.data is not None else {}

    def _set_retry_interval(self, retry: bool) -> None:
        interval = self._retry_interval if retry else self._normal_interval
        if self.update_interval != interval:
            self.logger.debug("Next ENTSO-e fetch in %s", interval)
            self.update_interval = interval

    # STORAGE: keep the raw prices across restarts
    async def _async_save_prices(self) -> None:
        if self._store is None:
            return
        keep_from = self.today - timedelta(days=1)
        await self._store.async_save(
            {
                "area": self.area,
                "period": self.period,
                "prices": {
                    ts.isoformat(): price
                    for ts, price in self._raw_prices.items()
                    if ts >= keep_from
                },
            }
        )

    async def async_load_stored_prices(self) -> None:
        """Start from the prices saved before the last restart, if still current."""
        if self._store is None:
            return
        stored = await self._store.async_load()
        if not stored:
            return
        if stored.get("area") != self.area or stored.get("period") != self.period:
            self.logger.debug("Stored prices are for another area or period, ignored")
            return
        keep_from = self.today - timedelta(days=1)
        try:
            raw = {
                ts: float(price)
                for ts, price in (
                    (datetime.fromisoformat(key).astimezone(), value)
                    for key, value in stored["prices"].items()
                )
                if ts >= keep_from
            }
            parsed = self.parse_hourprices(raw)
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            self.logger.warning("Ignoring the stored ENTSO-e prices: %s", exc)
            return
        if not raw:
            return
        self._raw_prices = raw
        self.data = parsed
        self.logger.debug(
            "Loaded %s stored prices, up to %s", len(raw), max(raw)
        )

    # ENTSO: check if we need to refresh the data. If we have None, or less than 20hrs left for today, or less than 20hrs tomorrow and its after 11
    def check_update_needed(self, now):
        if self.data is None:
            return True
        if len(self.get_data_today()) < MIN_HOURS:
            return True
        if len(self.get_data_tomorrow()) < MIN_HOURS and now.hour > 11:
            return True
        return False

    # ENTSO: new prices using an async job
    async def fetch_prices(self, start_date, end_date):
        try:
            async with asyncio.timeout(API_TOTAL_BUDGET):
                client = EntsoeClient(api_key=self.api_key, period=self.period)
                return await client.query_day_ahead_prices(
                    country_code=self.area, start=start_date, end=end_date
                )

        except EntsoeAuthError as exc:
            raise UpdateFailed("Unauthorized: Please check your API-key.") from exc
        except Exception as exc:
            reason = describe_error(exc, self.api_key)
            if self.data is not None and len(self.data) > 0:
                # The newest price holds until the end of its period.
                valid_until = max(self.data.keys()) + timedelta(
                    minutes=self.period_minutes
                )
                if valid_until > dt.now():
                    self.logger.warning(
                        "Warning the integration is running in degraded mode "
                        "(falling back on stored data up to %s) since fetching "
                        "the latest ENTSO-e prices failed: %s",
                        valid_until,
                        reason,
                    )
                    return self.data
                else:
                    raise UpdateFailed(
                        f"The latest available data is older than the current time. Therefore entities will no longer update. Error: {reason}"
                    ) from exc
            else:
                raise UpdateFailed(
                    f"Fetching data from Entso-e failed: {reason}"
                ) from exc

    @property
    def today(self):
        return dt.now().replace(hour=0, minute=0, second=0, microsecond=0)

    # ENTSO: Return the data for the given date
    def get_data(self, date):
        return {k: v for k, v in self.data.items() if k.date() == date.date()}

    # ENTSO: Return the data for today
    def get_data_today(self):
        return self.get_data(self.today)

    # ENTSO: Return the data for tomorrow
    def get_data_tomorrow(self):
        return self.get_data(self.today + timedelta(days=1))

    # ENTSO: Return the data for yesterday
    def get_data_yesterday(self):
        return self.get_data(self.today - timedelta(days=1))

    # SENSOR: Do we have data available for today
    def today_data_available(self):
        return len(self.get_data_today()) > MIN_HOURS

    @property
    def current_bucket_time(self):
        return bucket_time(dt.now(), self.period_minutes)

    # SENSOR: Get the current price
    def get_current_price(self) -> float | None:
        return self.data.get(self.current_bucket_time)

    # SENSOR: Get the next hour price
    def get_next_price(self) -> float | None:
        return self.data.get(
            self.current_bucket_time + timedelta(minutes=self.period_minutes)
        )

    # SENSOR: Get timestamped prices of today as attribute for Average Sensor
    def get_prices_today(self):
        return self.get_timestamped_prices(self.get_data_today())

    # SENSOR: Get timestamped prices of tomorrow as attribute for Average Sensor
    def get_prices_tomorrow(self):
        return self.get_timestamped_prices(self.get_data_tomorrow())

    # SENSOR: Get timestamped prices of today & tomorrow or yesterday & today as attribute for Average Sensor
    def get_prices(self):
        if len(self.data) > 48:
            return self.get_timestamped_prices(
                {hour: price for hour, price in self.data.items() if hour >= self.today}
            )
        return self.get_timestamped_prices(
            {
                hour: price
                for hour, price in self.data.items()
                if hour >= self.today - timedelta(days=1)
            }
        )

    # SENSOR: Timestamp the prices
    def get_timestamped_prices(self, hourprices):
        list = []
        for hour, price in hourprices.items():
            str_hour = str(hour)
            list.append({"time": str_hour, "price": price})
        return list

    # --------------------------------------------------------------------------------------------------------------------------------
    # ANALYSIS: this method is called by each sensor, each complete hour, and ensures the date and filtered hourprices are in line with the current time
    # we could still optimize as not every calculator mode needs hourly updates
    async def sync_calculator(self):
        now = dt.now()
        bucket = self.current_bucket_time
        async with self.lock:
            if (
                self.calculator_last_sync is None
                or self.calculator_last_sync != bucket
            ):
                self.logger.debug(
                    "The calculator needs to be synced with the current time"
                )
                if not self.data:
                    self.logger.debug("no data available yet, fetching data")
                    try:
                        await self._async_update_data()
                    except UpdateFailed as exc:
                        self.logger.warning(
                            f"Failed to fetch initial data during calculator sync: {exc}"
                        )
                        return

                current_date = now.date()
                if self._last_cleanup_date is None or self._last_cleanup_date != current_date:
                    self.logger.debug(
                        "new day detected: update today and filtered hourprices"
                    )
                    self._last_cleanup_date = current_date

                    # remove stale data
                    self.data = {
                        hour: price
                        for hour, price in self.data.items()
                        if hour >= self.today - timedelta(days=1)
                    }

            self.calculator_last_sync = bucket

    # ANALYSIS: filter the prices on which to apply the calculations based on the calculation_mode
    @property
    def _filtered_prices(self) -> dict:
        """
        Filter the prices based on the calculation mode.
        """
        # rotation = calculations made upon 24hrs today
        if self.calculation_mode == CALCULATION_MODE["rotation"]:
            return {
                ts: price
                for ts, price in self.data.items()
                if self.today <= ts < self.today + timedelta(days=1)
            }
        # sliding = calculations made on all data from the current bucket and beyond (future data only)
        elif self.calculation_mode == CALCULATION_MODE["sliding"]:
            return {ts: price for ts, price in self.data.items() if ts >= self.current_bucket_time}
        # publish >48 hrs of data = calculations made on all data of today and tomorrow (48 hrs)
        elif (
                self.calculation_mode == CALCULATION_MODE["publish"] and len(self.data) > 48
        ):
            return {ts: price for ts, price in self.data.items() if ts >= self.today}
        # publish <=48 hrs of data = calculations made on all data of yesterday and today (48 hrs)
        elif self.calculation_mode == CALCULATION_MODE["publish"]:
            return {
                ts: price
                for ts, price in self.data.items()
                if ts >= self.today - timedelta(days=1)
            }

        self.logger.error("Unknown calculation mode, returning empty filtered prices")
        return {}

    # ANALYSIS: Get max price in filtered period
    def get_max_price(self):
        prices = self._filtered_prices
        if not prices:
            return None
        return max(prices.values())

    # ANALYSIS: Get min price in filtered period
    def get_min_price(self):
        prices = self._filtered_prices
        if not prices:
            return None
        return min(prices.values())

    # ANALYSIS: Get timestamp of max price in filtered period
    def get_max_time(self):
        prices = self._filtered_prices
        if not prices:
            return None
        return max(prices, key=prices.get)

    # ANALYSIS: Get timestamp of min price in filtered period
    def get_min_time(self):
        prices = self._filtered_prices
        if not prices:
            return None
        return min(prices, key=prices.get)

    # ANALYSIS: Get avg price in filtered period
    def get_avg_price(self):
        prices = self._filtered_prices
        if not prices:
            return None
        return round(
            sum(prices.values()) / len(prices.values()),
            5,
        )

    # ANALYSIS: Get percentage of current price relative to maximum of filtered period
    def get_percentage_of_max(self):
        current_price = self.get_current_price()
        max_price = self.get_max_price()
        if current_price is None or max_price is None or max_price == 0:
            return None
        return round(current_price / max_price * 100, 1)

    # ANALYSIS: Get percentage of current price relative to spread (max-min) of filtered period
    def get_percentage_of_range(self):
        current_price = self.get_current_price()
        min_price = self.get_min_price()
        max_price = self.get_max_price()
        if current_price is None or min_price is None or max_price is None:
            return None
        spread = max_price - min_price
        if spread == 0:
            return 100.0  # If all prices are the same, current is always 100% of range
        current = current_price - min_price
        return round(current / spread * 100, 1)

    # --------------------------------------------------------------------------------------------------------------------------------
    # SERVICES: returns data from the coordinator cache, or directly from ENTSO when not availble
    async def get_energy_prices(self, start_date, end_date):
        # check if we have the data already
        if (
                len(self.get_data(start_date)) > MIN_HOURS
                and len(self.get_data(end_date)) > MIN_HOURS
        ):
            self.logger.debug("return prices from coordinator cache.")
            return {
                k: v
                for k, v in self.data.items()
                if k.date() >= start_date.date() and k.date() <= end_date.date()
            }
        try:
            data = await self.fetch_prices(start_date, end_date)
        except UpdateFailed as exc:
            raise HomeAssistantError(
                f"Failed to fetch energy prices from ENTSO-e: {exc}"
            ) from exc
        if data is self.data:
            # Degraded mode: return filtered cached data (already parsed)
            return {
                k: v
                for k, v in data.items()
                if k.date() >= start_date.date() and k.date() <= end_date.date()
            }
        return self.parse_hourprices(data)
