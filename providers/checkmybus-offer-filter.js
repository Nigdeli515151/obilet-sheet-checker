// Internal adapter contract, not CheckMyBus's API schema.
// displayPrice, when present, must be the complete displayed price including footnotes.
// priceHasAsterisk, when present, must come from the provider's confirmed marker.
export function filterCheckMyBusOffers(offers) {
  if (!Array.isArray(offers)) throw new TypeError("Expected a list of offers");
  const eligible = [];
  let starred = 0;
  let unverified = 0;
  for (const offer of offers) {
    const label = typeof offer?.displayPrice === "string" ? offer.displayPrice.normalize("NFKC").trim() : "";
    if (offer?.priceHasAsterisk === true || /[*∗﹡✱]/u.test(label)) {
      starred++;
      continue;
    }
    if (offer?.priceHasAsterisk !== false && (!label || !/\d/u.test(label))) {
      unverified++;
      continue;
    }
    eligible.push(offer);
  }
  return { eligible, starred, unverified };
}
