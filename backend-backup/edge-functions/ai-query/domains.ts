// F-relevance (2026-09-25): specializovane zdroje (UOHS, IFRS, metodiky uradu...)
// casto ziskaji vysoke skore podobnosti i na obecne dotazy, kde vubec nejsou
// relevantni (obecne pravni terminy se prekryvaji). Kdyz dotaz jejich domenu
// vubec nezminuje, jejich skore pred razenim snizime, aby v top-N neprebily
// obecne pravo (NOZ, judikatura...).
export const SPECIALIZED_DOC_TYPES = new Set([
  "rozhodnuti_uohs", "soudni_prezkum_uohs", "metodika", "cus_podnikatele",
  "predpis_eu", "metodika_fs", "metodika_celni", "metodika_mv",
  "metodika_eru", "metodika_mmr", "metodika_uoou", "metodika_ifrs",
]);

const SPECIALIZED_DOMAIN_HINTS: Record<string, RegExp> = {
  // \b v JS nezna pismena s diakritikou, "\bÚOHS\b" proto nikdy nesedelo.
  rozhodnuti_uohs: /(?<!\p{L})ÚOHS(?!\p{L})|hospod[aá]řsk[ée] sout[eě][žz]|ve[rř]ejn[ée] zak[aá]zky|kart[ea]l/iu,
  soudni_prezkum_uohs: /(?<!\p{L})ÚOHS(?!\p{L})|hospod[aá]řsk[ée] sout[eě][žz]|ve[rř]ejn[ée] zak[aá]zky/iu,
  metodika_ifrs: /\bIFRS\b|\bIAS\b|mezin[aá]rodn[ií] ú[cč]etn[ií]/i,
  cus_podnikatele: /(?<!\p{L})[cč][uú]\.?s(?!\p{L})|[cč]esk\p{L}* ú[cč]etn\p{L}* standard/iu,
  // GDPR (2016/679) je ulozene jako predpis EU, dotazy na nej ale EU nezminuji.
  predpis_eu: /\bEU\b|evropsk[aá] unie|na[rř][ií]zen[ií] \(EU\)|sm[eě]rnice|osobn\p{L}* [uú]daj|(?<!\p{L})GDPR(?!\p{L})/iu,
  metodika_fs: /finan[cč]n[ií] spr[aá]v|da[nň]ov|\bDPH\b/i,
  metodika_celni: /celn[ií]|\bcla\b/i,
  metodika_mv: /minist?erstv[ao] vnitra|ve[rř]ejn[aá] spr[aá]va/i,
  metodika_eru: /energetick[yý] regula[cč]n[ií]|(?<!\p{L})ERÚ(?!\p{L})|energetik/iu,
  metodika_mmr: /stavebn[ií] z[aá]kon|[uú]zemn[ií] pl[aá]n|minist?erstv[ao] pro m[ií]stn[ií] rozvoj/i,
  metodika_uoou: /osobn\p{L}* [uú]daj|(?<!\p{L})GDPR(?!\p{L})|(?<!\p{L})ÚOOÚ(?!\p{L})/iu,
  metodika: /metodik/i,
};

export function isSpecializedDomainQuery(q: string): boolean {
  return Object.values(SPECIALIZED_DOMAIN_HINTS).some((re) => re.test(q));
}

function matchesOwnDomain(docType: string, q: string): boolean {
  const re = SPECIALIZED_DOMAIN_HINTS[docType];
  return re ? re.test(q) : false;
}

export function downweightSpecialized<T extends { doc_type?: string; similarity?: number }>(arr: T[], query: string, factor: number): T[] {
  return arr.map((m) => {
    const dt = (m as any).doc_type;
    if (dt && SPECIALIZED_DOC_TYPES.has(dt) && !matchesOwnDomain(dt, query)) {
      return { ...m, similarity: (m.similarity ?? 0) * factor };
    }
    return m;
  });
}

// Uctovani obci, kraju, prispevkovych organizaci a organizacnich slozek statu: plati pro ne
// ČÚS 701-710, i kdyz uzivatel standardy nezmini.
const PUBLIC_UNIT_RE =
  /p[rř][ií]sp[eě]vkov\p{L}* organizac|organiza[cč]n\p{L}* slo[zž]|(?<!\p{L})(?:obec|obc\p{L}{1,3}|kraj\p{L}{0,3})(?!\p{L})|st[aá]tn\p{L}* fond|vybran\p{L}* [uú][cč]etn/iu;
const ACCOUNTING_RE =
  /[uú][cč]t(?!\p{L}*[aá]rn)|[uú][cč]et|transfer|dotac|od(?:e)?pis|opravn\p{L}* polo[zž]|z[aá]sob|rezerv|[cč]asov\p{L}* rozli[sš]|inventari/iu;

export function isPublicAccountingQuery(q: string): boolean {
  return PUBLIC_UNIT_RE.test(q) && ACCOUNTING_RE.test(q);
}
