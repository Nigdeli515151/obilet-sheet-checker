// Internal format for an approved CheckMyBus feed. Use the reservation
// platform field, not the bus company/operator field.
const platforms = new Set(["obilet", "flixbus"]);

export function selectCheckMyBusPlatforms(offers) {
  if (!Array.isArray(offers)) throw new TypeError("Expected a list of offers");
  return offers.filter(offer => {
    const name = offer?.bookingPlatform;
    if (typeof name !== "string") return false;
    return platforms.has(name.normalize("NFKC").trim().toLowerCase());
  });
}
