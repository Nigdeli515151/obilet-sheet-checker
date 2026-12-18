import assert from "node:assert/strict";
import { test } from "node:test";
import { selectCheckMyBusPlatforms } from "./checkmybus-platform-filter.js";

test("a ticket operator is not the booking platform", () => {
  const offers = [
    { bookingPlatform: "Obilet", operator: "Metro Turizm", price: "615,00 ₺" },
    { bookingPlatform: "FlixBus", operator: "Kamil Koç", price: "599,00 ₺*" },
    { bookingPlatform: "Busbud", operator: "FlixBus", price: "600,00 ₺" },
    { bookingPlatform: "12Go Asia", operator: "Metro Turizm", price: "580,00 ₺" },
    { operator: "Obilet", price: "450,00 ₺" }
  ];
  assert.deepEqual(selectCheckMyBusPlatforms(offers), offers.slice(0, 2));
});

test("an empty route or a route without approved platforms returns no offers", () => {
  assert.deepEqual(selectCheckMyBusPlatforms([]), []);
  assert.deepEqual(selectCheckMyBusPlatforms([{ bookingPlatform: "Busbud" }]), []);
});

test("unknown provider responses fail rather than pretending to have no offers", () => {
  assert.throws(() => selectCheckMyBusPlatforms({ status: 403 }), TypeError);
});
