"""Where a site is pinned, and how far that pin is trusted.

Run with: python -m unittest discover -s tests -v   (no network needed)

Every address below is a real one from the CRM watch list. Most of them were
pinned on the centre of their suburb until Dec 2026.
"""
import sys
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import addressing  # noqa: E402
import geocode  # noqa: E402
import nexy_leads  # noqa: E402
import scrape  # noqa: E402
import verify  # noqa: E402
from addressing import parse_address  # noqa: E402
from geocode import Areas, Site, VicmapGeocoder  # noqa: E402


def road(p):
    return p.road.label() if p.road else None


class AddressParsing(unittest.TestCase):
    def test_the_chemist_warehouse_that_started_this(self):
        p = parse_address("Retail 1 45 to 49 Main Road", "Lower Plenty", "3093")
        self.assertEqual((p.kind, p.number, road(p)), ("address", (45, 49), "Main Road"))

    def test_unit_and_tenancy_labels_are_not_the_street_number(self):
        cases = {
            "Shop 3, 5 & 6 338-390 Racecourse Rd": ((338, 390), "Racecourse Road"),
            "Shops 6 & 7 103-105 Watsonia Rd": ((103, 105), "Watsonia Road"),
            "Showroom 1 1019 Centre Road": ((1019, 1019), "Centre Road"),
            "Level 1/670 Chapel Street": ((670, 670), "Chapel Street"),
            "94/72-82 Princes Drive": ((72, 82), "Princes Drive"),
            "2 / 658 Church St": ((658, 658), "Church Street"),
            "T23, 1 Champ St": ((1, 1), "Champ Street"),
            "Ground Floor 125-127 Lower Plenty Rd": ((125, 127), "Lower Plenty Road"),
            "Delacombe Centre Stage Two, LFR2 - 331 Glenelg Hwy": ((331, 331), "Glenelg Highway"),
            "Shop T13, HomeCo Cranbourne 398 South Gippsland Highway": ((398, 398), "South Gippsland Highway"),
            "Unit 1, 1097 - 1111 High Street": ((1097, 1111), "High Street"),
        }
        for address, want in cases.items():
            p = parse_address(address, "Somewhere", "3000")
            self.assertEqual((p.number, road(p)), want, address)

    def test_a_shop_number_alone_is_not_a_street_number(self):
        p = parse_address("Shop 4 Main Street", "Pakenham", "3810")
        self.assertEqual((p.kind, p.number, road(p)), ("street", None, "Main Street"))

    def test_suburb_and_postcode_repeated_in_the_address_are_dropped(self):
        p = parse_address("387 Keilor Road, NIDDRIE, 3042", "NIDDRIE", "3042")
        self.assertEqual((p.number, road(p)), ((387, 387), "Keilor Road"))
        p = parse_address("Mount Alexander Road, ASCOT VALE, 3032", "ASCOT VALE", "3032")
        self.assertEqual((p.kind, road(p)), ("street", "Mount Alexander Road"))
        # ...but a street named after its suburb keeps its name
        p = parse_address("Wasonia Road, WATSONIA", "WATSONIA", "")
        self.assertEqual(road(p), "Wasonia Road")

    def test_place_names_in_front_of_the_address(self):
        p = parse_address("Summerhill SC, 850 Plenty Rd", "Reservoir", "3073")
        self.assertEqual((p.number, road(p), p.place), ((850, 850), "Plenty Road", "Summerhill SC"))
        p = parse_address("Mildura Deakin, 395 Deakin Ave", "Mildura", "3500")
        self.assertEqual((p.number, road(p)), ((395, 395), "Deakin Avenue"))

    def test_corners(self):
        cases = {
            "Rowville, Cnr Fulham And Stud Rd": ("Fulham", "Stud Road"),
            "The Mall, Cnr Floriston & Chandler Rds": ("Floriston Road", "Chandler Road"),
            "Maroondah Hwy & Exeter Rd": ("Maroondah Highway", "Exeter Road"),
            "Cnr Murray Street, McKenzie St": ("Murray Street", "McKenzie Street"),
            "Cnr Milleara Road, Buckley Str": ("Milleara Road", "Buckley Street"),
            "Burgundy St & Cnr Lower Heidelberg Rd": ("Burgundy Street", "Lower Heidelberg Road"),
            "Corner Church and Bridge Rd": ("Church", "Bridge Road"),
            "Cnr Blackburn & Doncaster Roads": ("Blackburn Road", "Doncaster Road"),
        }
        for address, want in cases.items():
            p = parse_address(address, "Somewhere", "3000")
            self.assertEqual((p.kind, road(p), p.cross.label() if p.cross else None), ("corner",) + want, address)

    def test_a_numbered_address_on_a_corner_keeps_both(self):
        p = parse_address("Preston, 411-423 Bell St Cnr St Georges Rd", "Preston", "3072")
        self.assertEqual((p.kind, p.number, road(p), p.cross.label()), ("address", (411, 423), "Bell Street", "St Georges Road"))
        p = parse_address("423 North Road (Cnr Malane St)", "Ormond", "3204")
        self.assertEqual((p.number, road(p), p.cross.label()), ((423, 423), "North Road", "Malane Street"))

    def test_saint_is_not_a_street_type_and_typos_are_read(self):
        self.assertEqual(road(parse_address("12 St Georges Rd", "Northcote", "3070")), "St Georges Road")
        self.assertEqual(road(parse_address("24 Kurdie Stree, Cobden", "Cobden", "3266")), "Kurdie Street")
        self.assertEqual(road(parse_address("10/ 1095 Frankston - Dandenong Road", "Carrum Downs", "3201")),
                         "Frankston-Dandenong Road")
        self.assertEqual(road(parse_address("71-75 Doherty's Rd", "Altona North", "3025")), "Dohertys Road")

    def test_roads_with_no_type(self):
        p = parse_address("12 The Esplanade", "Cowes", "3922")
        self.assertEqual((p.number, p.road.name, p.road.type), ((12, 12), "THE ESPLANADE", ""))
        p = parse_address("32 Broadway", "Reservoir", "3073")
        self.assertEqual((p.number, p.road.name), ((32, 32), "BROADWAY"))

    def test_what_is_not_an_address_is_not_guessed_at(self):
        self.assertEqual(parse_address("PO Box 123", "Carrum Downs", "3201").kind, "empty")
        self.assertEqual(parse_address("", "Kingsville", "3012").kind, "empty")
        self.assertEqual(parse_address("Shop 2, Plaza", "Seaspray", "3851").kind, "place")
        self.assertEqual(parse_address("12 Something", "X", "").kind, "empty")
        # a shopping centre is not a road
        self.assertEqual(parse_address("The Mall", "Boronia", "3155").kind, "place")

    def test_locality_written_inside_the_address(self):
        self.assertEqual(addressing.locality_from_address("440 Docklands Dr, Docklands VIC 3008, Australia"),
                         ("Docklands", "3008"))
        self.assertEqual(addressing.locality_from_address("1341 Dandenong Road, Chadstone, VIC 3148"),
                         ("Chadstone", "3148"))
        self.assertEqual(addressing.locality_variants("MT ELIZA"), ["MT ELIZA", "MOUNT ELIZA"])
        self.assertEqual(addressing.locality_variants("Keysborough South"), ["KEYSBOROUGH SOUTH", "KEYSBOROUGH"])
        self.assertIn("NARRE WARREN SOUTH", addressing.locality_variants("Narre-Warren South"))

    def test_street_for_matching_is_blank_for_corners(self):
        self.assertEqual(addressing.street_for_matching("292-298 Sydney Road, BRUNSWICK, 3056", "BRUNSWICK", "3056"), "Sydney Road")
        self.assertEqual(addressing.street_for_matching("Cnr Sydney Rd & Moreland Rd", "Brunswick", "3056"), "")

    def test_the_old_street_extractor_now_reads_these(self):
        self.assertEqual(scrape.extract_street_from_address("Retail 1 45 to 49 Main Road", "Lower Plenty", "3093"), "Main Road")
        self.assertEqual(scrape.extract_street_from_address("123 Sydney Rd"), "Sydney Road")


# ---------------------------------------------------------------------------
# The address register
# ---------------------------------------------------------------------------
AREAS = Areas({"LOWER PLENTY": [-37.7555, 145.0982, -37.7215, 145.1377],
               "HEIDELBERG": [-37.76, 145.056, -37.742, 145.086],
               "HEIDELBERG HEIGHTS": [-37.755, 145.0461, -37.7294, 145.0608],
               "BELLFIELD (GREATER MELBOURNE)": [-37.757, 145.03, -37.747, 145.045],
               "BELLFIELD (GRAMPIANS)": [-37.2, 142.5, -37.1, 142.6],
               "KEYSBOROUGH": [-38.033, 145.137, -37.98, 145.195],
               "MELBOURNE": [-37.8265, 144.9409, -37.7987, 144.9891],
               "CRANBOURNE": [-38.125, 145.255, -38.085, 145.305]},
              {"3093": [-37.7551, 145.0982, -37.7214, 145.1377], "3081": [-37.76, 145.03, -37.72, 145.06],
               "3337": [-37.74, 144.52, -37.63, 144.63]}, "2026-12-04")


def addr(h1, h2, name, rtype, locality, postcode, lat, lng, suffix=None):
    return {"attributes": {"house_number_1": h1, "house_number_2": h2, "road_name": name, "road_type": rtype,
                           "road_suffix": suffix, "locality_name": locality, "postcode": postcode},
            "geometry": {"x": lng, "y": lat}}


def seg(name, rtype, locality, frm, to, pts, alias=None):
    return {"attributes": {"road_name": name, "road_type": rtype, "road_suffix": None,
                           "road_name_1": alias, "road_type_1": "ROAD" if alias else None,
                           "road_name_2": None, "road_type_2": None,
                           "left_locality": locality, "right_locality": locality, "from_ufi": frm, "to_ufi": to},
            "geometry": {"paths": [[[lng, lat] for lat, lng in pts]]}}


MAIN_RD = [addr(43, None, "MAIN", "ROAD", "LOWER PLENTY", "3093", -37.728406, 145.11062),
           addr(45, None, "MAIN", "ROAD", "LOWER PLENTY", "3093", -37.728229, 145.11096),
           addr(47, 49, "MAIN", "ROAD", "LOWER PLENTY", "3093", -37.728229, 145.11096),
           addr(50, None, "MAIN", "ROAD", "LOWER PLENTY", "3093", -37.728135, 145.11206),
           addr(61, None, "MAIN", "ROAD", "LOWER PLENTY", "3093", -37.7279, 145.1125)]


def lower_plenty(address="Retail 1 45 to 49 Main Road", suburb="Lower Plenty", postcode="3093"):
    return Site.build("k", "Chemist Warehouse - Lower Plenty", address, suburb, postcode, AREAS)


class AreasTests(unittest.TestCase):
    def test_a_real_suburb_is_searched_in_its_own_box(self):
        names, box = AREAS.locate(["LOWER PLENTY"], "3093")
        self.assertEqual(names, ["LOWER PLENTY"])
        self.assertEqual(box, AREAS.localities["LOWER PLENTY"])

    def test_a_name_the_register_does_not_use_falls_back_to_the_postcode(self):
        names, box = AREAS.locate(["HEIDELBERG WEST"], "3081")
        self.assertEqual((names, box), ([], AREAS.postcodes["3081"]))

    def test_two_localities_of_one_name_are_told_apart_by_postcode(self):
        names, _ = AREAS.locate(["BELLFIELD"], "3081")
        self.assertEqual(names, ["BELLFIELD (GREATER MELBOURNE)"])
        self.assertEqual(AREAS.locate(["BELLFIELD"], "")[0], [])  # no postcode: do not guess

    def test_the_city_written_in_the_suburb_box_gives_way_to_the_postcode(self):
        # 'High Street, MELBOURNE, 3337' is Melton, 35 km from the CBD.
        names, box = AREAS.locate(["MELBOURNE"], "3337")
        self.assertEqual((names, box), ([], AREAS.postcodes["3337"]))
        self.assertEqual(AREAS.locate(["MELBOURNE"], "")[0], ["MELBOURNE"])

    def test_part_of_a_suburb_is_looked_up_under_the_suburb(self):
        site = Site.build("k", "McDonalds", "211-215 Hutton Rd", "Keysborough South", "", AREAS)
        self.assertEqual(site.localities, ["KEYSBOROUGH"])

    def test_interstate_sites_are_not_sent_to_the_victorian_register(self):
        site = Site.build("k", "Clinic", "16 Lindsay Rd", "Buderim", "4556", AREAS)
        self.assertFalse(site.in_victoria)
        self.assertEqual(VicmapGeocoder(fetch=lambda *a, **k: self.fail("asked"), workers=1).resolve([site]), ({}, set()))


class AddressPoints(unittest.TestCase):
    def test_the_shop_is_pinned_on_its_building_not_the_suburb(self):
        res = geocode.resolve_from_address_rows(lower_plenty(), MAIN_RD)
        self.assertEqual((res["geocoded"], res["via"]), ("address", "vicmap-address"))
        self.assertAlmostEqual(res["lat"], -37.728229, places=5)
        self.assertAlmostEqual(res["lng"], 145.11096, places=5)
        self.assertIn("45 MAIN ROAD LOWER PLENTY 3093", res["matched"])
        self.assertEqual(res["road"], "Main Road")
        # 1.2 km from where it used to sit
        self.assertGreater(geocode.haversine_m(res["lat"], res["lng"], -37.7388437, 145.116224), 1000)

    def test_a_missing_number_is_placed_between_its_neighbours(self):
        res = geocode.resolve_from_address_rows(lower_plenty("55 Main Road"), MAIN_RD)
        self.assertEqual((res["geocoded"], res["via"]), ("address", "vicmap-interpolated"))
        self.assertIn("between 49 and 61", res["matched"])  # 47-49 and 61: the odd side, not number 50 opposite
        self.assertTrue(-37.7283 < res["lat"] < -37.7278)

    def test_neighbours_too_far_apart_only_give_the_street(self):
        rows = [addr(100, None, "MAIN", "ROAD", "LOWER PLENTY", "3093", -37.72, 145.10),
                addr(900, None, "MAIN", "ROAD", "LOWER PLENTY", "3093", -37.74, 145.13)]
        res = geocode.resolve_from_address_rows(lower_plenty("500 Main Road"), rows)
        self.assertEqual(res["geocoded"], "street")

    def test_past_the_last_known_number(self):
        near = geocode.resolve_from_address_rows(lower_plenty("63 Main Road"), MAIN_RD)
        far = geocode.resolve_from_address_rows(lower_plenty("199 Main Road"), MAIN_RD)
        self.assertEqual((near["geocoded"], near["via"]), ("address", "vicmap-near"))
        self.assertEqual(far["geocoded"], "street")

    def test_the_stated_suburb_wins_over_a_same_named_road_next_door(self):
        rows = MAIN_RD + [addr(45, None, "MAIN", "ROAD", "ELTHAM", "3095", -37.71, 145.15)]
        res = geocode.resolve_from_address_rows(lower_plenty(), rows)
        self.assertEqual(res["locality"], "LOWER PLENTY")

    def test_an_address_just_over_the_boundary_is_found_and_said_so(self):
        site = Site.build("k", "McDonalds Heidelberg", "Heidelberg, 120 Bell St", "Heidelberg", "3084", AREAS)
        rows = [addr(120, None, "BELL", "STREET", "HEIDELBERG HEIGHTS", "3081", -37.75306, 145.05167)]
        res = geocode.resolve_from_address_rows(site, rows)
        self.assertEqual(res["geocoded"], "address")
        self.assertIn("Heidelberg Heights, not Heidelberg", res["matched"])
        # ...but only the exact number is believed across a boundary
        res = geocode.resolve_from_address_rows(site, [addr(110, None, "BELL", "STREET", "HEIDELBERG HEIGHTS", "3081", -37.753, 145.052),
                                                       addr(130, None, "BELL", "STREET", "HEIDELBERG HEIGHTS", "3081", -37.753, 145.051)])
        self.assertEqual(res["geocoded"], "street")

    def test_the_same_number_in_two_neighbouring_suburbs(self):
        # 191 Canterbury Road exists in Heathmont and in Bayswater North. The CRM says "Bayswater 3153".
        areas = Areas({"BAYSWATER": [-37.8596, 145.2383, -37.8335, 145.2873], "BAYSWATER NORTH": [-37.8379, 145.2588, -37.8133, 145.3058],
                       "HEATHMONT": [-37.84, 145.23, -37.82, 145.26]}, {"3153": [-37.86, 145.238, -37.813, 145.306]}, "2026-12-04")
        heathmont = addr(191, None, "CANTERBURY", "ROAD", "HEATHMONT", "3135", -37.8321, 145.2416)
        bays_nth = addr(191, None, "CANTERBURY", "ROAD", "BAYSWATER NORTH", "3153", -37.8286, 145.2814)
        site = Site.build("k", "SCA Bayswater", "191 Canterbury Road", "Bayswater", "3153", areas)
        self.assertEqual(geocode.resolve_from_address_rows(site, [heathmont, bays_nth])["locality"], "BAYSWATER NORTH")
        # with no postcode to go on, the suburb of the same family still wins
        site = Site.build("k", "SCA Bayswater", "191 Canterbury Road", "Bayswater", "", areas)
        self.assertEqual(geocode.resolve_from_address_rows(site, [heathmont, bays_nth])["locality"], "BAYSWATER NORTH")

        # ...and a neighbour found in the first, tight look does not stop the wider look finding the right one
        def fetch(layer, where, fields, box, geometry=True, distinct=False):
            if layer != "address" or distinct:
                return []
            return [heathmont, bays_nth] if box[2] > -37.829 else [heathmont]
        site = Site.build("k", "SCA Bayswater", "191 Canterbury Road", "Bayswater", "3153", areas)
        res, _ = VicmapGeocoder(fetch=fetch, workers=1, log=lambda m: None).resolve([site])
        self.assertEqual(res["k"]["locality"], "BAYSWATER NORTH")
        self.assertNotIn("_rank", res["k"])

    def test_wrong_road_type_in_the_crm_is_tolerated_and_noted(self):
        res = geocode.resolve_from_address_rows(lower_plenty("45 Main Street"), MAIN_RD)
        self.assertEqual(res["geocoded"], "address")
        self.assertIn("CRM says Main Street", res["matched"])

    def test_a_plaza_or_square_of_the_same_name_is_a_different_place(self):
        site = Site.build("k", "Shop", "1045 Pt Nepean Rd", "Lower Plenty", "3093", AREAS)
        self.assertIn("POINT NEPEAN", site.parsed.road.name_variants())      # Pt after a number is Point
        rows = [addr(9, 19, "NEPEAN", "PLAZA", "LOWER PLENTY", "3093", -37.73, 145.11)]
        self.assertIsNone(geocode.resolve_from_address_rows(lower_plenty("1045 Nepean Road"), rows))

    def test_a_road_with_no_type_in_the_register_matches_however_the_crm_types_it(self):
        rows = [addr(192, 202, "BROADWAY", None, "LOWER PLENTY", "3093", -37.73, 145.11)]
        res = geocode.resolve_from_address_rows(lower_plenty("192-202 Broadway St"), rows)
        self.assertEqual((res["geocoded"], res["road"]), ("address", "Broadway"))

    def test_a_centre_with_many_points_at_one_number_is_still_one_address(self):
        rows = [addr(619, None, "MAIN", "ROAD", "LOWER PLENTY", "3093", -37.730 - i * 0.002, 145.110 + i * 0.002) for i in range(5)]
        rows.append(addr(600, 700, "MAIN", "ROAD", "LOWER PLENTY", "3093", -37.75, 145.13))   # a loose range that also covers 619
        res = geocode.resolve_from_address_rows(lower_plenty("Shop G038, 619 Main Road"), rows)
        self.assertEqual(res["geocoded"], "address")
        self.assertIn("619 MAIN ROAD", res["matched"])
        self.assertAlmostEqual(res["lat"], -37.734, places=3)                # the centre's own points, not the loose range

    def test_next_door_to_a_known_number_is_good_enough_when_the_other_neighbour_is_far(self):
        rows = [addr(35, None, "MAIN", "ROAD", "LOWER PLENTY", "3093", -37.728, 145.110),
                addr(75, None, "MAIN", "ROAD", "LOWER PLENTY", "3093", -37.722, 145.120)]
        near = geocode.resolve_from_address_rows(lower_plenty("37 Main Road"), rows)
        mid = geocode.resolve_from_address_rows(lower_plenty("55 Main Road"), rows)
        self.assertEqual((near["geocoded"], near["via"]), ("address", "vicmap-near"))
        self.assertEqual(mid["geocoded"], "street")

    def test_how_the_register_files_awkward_names(self):
        v = addressing.road_name_variants
        self.assertIn("KINGS", v("KINGSWAY"))
        self.assertIn("SOUTH GIPPSLAND", v("S GIPPSLAND"))
        self.assertIn("LINSELL", v("S LINSELL"))
        self.assertIn("LITTLE MALOP", v("LT MALOP"))
        self.assertIn("HIGH STREET", v("HIGH ST"))
        self.assertIn("ESPLANADE", v("THE ESPLANADE"))
        self.assertIn("THE ESPLANADE", v("ESPLANADE"))

    def test_rows_for_another_road_place_nothing(self):
        self.assertIsNone(geocode.resolve_from_address_rows(lower_plenty("45 Para Road"), MAIN_RD))


class RoadNetwork(unittest.TestCase):
    FULHAM = seg("FULHAM", "ROAD", "KEYSBOROUGH", 1, 2, [(-38.00, 145.150), (-38.00, 145.160)])
    STUD = seg("STUD", "ROAD", "KEYSBOROUGH", 2, 3, [(-38.00, 145.160), (-38.01, 145.160)])
    FAR = seg("EXETER", "ROAD", "KEYSBOROUGH", 8, 9, [(-38.03, 145.19), (-38.031, 145.19)])

    def site(self, address):
        return Site.build("k", "McDonalds", address, "Keysborough", "3173", AREAS)

    def test_a_corner_is_the_node_the_two_roads_share(self):
        res = geocode.resolve_from_road_rows(self.site("Cnr Fulham And Stud Rd"), [self.FULHAM, self.STUD])
        self.assertEqual((res["geocoded"], res["via"]), ("address", "vicmap-corner"))
        self.assertAlmostEqual(res["lat"], -38.00, places=5)
        self.assertAlmostEqual(res["lng"], 145.160, places=5)
        self.assertNotIn("road", res)  # a corner fronts two roads: neither is recorded as "the" street

    def test_roads_that_pass_within_a_few_metres_still_make_a_corner(self):
        stud = seg("STUD", "ROAD", "KEYSBOROUGH", 7, 3, [(-38.0003, 145.1601), (-38.01, 145.160)])
        res = geocode.resolve_from_road_rows(self.site("Cnr Fulham And Stud Rd"), [self.FULHAM, stud])
        self.assertEqual(res["via"], "vicmap-corner")

    def test_roads_that_never_meet_only_give_the_street(self):
        res = geocode.resolve_from_road_rows(self.site("Fulham Rd & Exeter Rd"), [self.FULHAM, self.FAR])
        self.assertEqual((res["geocoded"], res["via"]), ("street", "vicmap-street"))
        self.assertIn("do not meet", res["matched"])

    def test_a_road_with_no_number_is_pinned_on_the_road_at_street_level(self):
        res = geocode.resolve_from_road_rows(self.site("Fulham Road"), [self.FULHAM])
        self.assertEqual((res["geocoded"], res["road"]), ("street", "Fulham Road"))
        self.assertIn(round(res["lng"], 3), (145.150, 145.160))  # a vertex of the road itself

    def test_another_name_must_cover_the_road_through_the_suburb_to_count(self):
        site = self.site("1787 Hume Highway")
        hume = [seg("HUME", "HIGHWAY", "KEYSBOROUGH", i, i + 1, [(-38.0, 145.15), (-38.0, 145.16)], alias="SYDNEY") for i in range(5)]
        lane = seg("HUME", "HIGHWAY", "KEYSBOROUGH", 9, 10, [(-38.0, 145.16), (-38.0, 145.17)], alias="SERVICE")
        self.assertEqual(geocode.colisted_names(site, site.parsed.road, hume + [lane]), [("SYDNEY", "ROAD")])
        # one segment out of six is a slip lane, not the road's other name
        self.assertEqual(geocode.colisted_names(site, site.parsed.road, [lane] + [
            seg("HUME", "HIGHWAY", "KEYSBOROUGH", i, i + 1, [(-38.0, 145.15), (-38.0, 145.16)]) for i in range(5)]), [])

    def test_a_mall_of_the_same_name_is_not_the_street(self):
        mall = seg("FULHAM", "MALL", "KEYSBOROUGH", 1, 2, [(-38.0, 145.15), (-38.0, 145.16)])
        self.assertIsNone(geocode.resolve_from_road_rows(self.site("Fulham Street"), [mall]))
        # ...but Road for Street is the usual slip, and is accepted
        self.assertEqual(geocode.resolve_from_road_rows(self.site("Fulham Street"), [self.FULHAM])["geocoded"], "street")

    def test_a_highway_is_found_under_its_local_name(self):
        hwy = seg("LONSDALE", "STREET", "KEYSBOROUGH", 1, 2, [(-38.0, 145.15), (-38.0, 145.16)], alias="PRINCES")
        res = geocode.resolve_from_road_rows(self.site("Princes Road"), [hwy])
        self.assertEqual(res["geocoded"], "street")

    def test_near_miss_road_names_are_corrected_but_not_guessed(self):
        known = [("WATSONIA", "ROAD"), ("PASCOE VALE", "ROAD"), ("PRINCES", "HIGHWAY"), ("HIGH", "STREET"), ("HIGHETT", "ROAD")]
        fix = lambda name, rtype="ROAD": geocode.correct_road(addressing.Road(name, rtype), known)  # noqa: E731
        self.assertEqual(fix("WASONIA").name, "WATSONIA")
        self.assertEqual(fix("PASCOEVALE").name, "PASCOE VALE")
        self.assertEqual(fix("PRINCESS", "HIGHWAY").name, "PRINCES")
        self.assertIsNone(fix("SMITH"))
        self.assertIsNone(fix("MAIN"))
        self.assertEqual(geocode.correct_road(addressing.Road("MYER", "STREET"), [("MYERS", "STREET"), ("HIGH", "STREET")]).name, "MYERS")
        # the stated type is tried first, then a type it is commonly mistaken for
        self.assertEqual(geocode.correct_road(addressing.Road("OLGILVIE", "STREET"), [("OGILVIE", "AVENUE"), ("HIGH", "STREET")]).label(), "Ogilvie Avenue")
        self.assertEqual(geocode.correct_road(addressing.Road("SYNOTT", "STREET"), [("SYNNOT", "STREET")]).name, "SYNNOT")
        # two candidates about as close as each other: no guess
        self.assertIsNone(geocode.correct_road(addressing.Road("HIGHET", "ROAD"), [("HIGHETT", "ROAD"), ("HIGHETS", "ROAD")]))


class GeocoderFlow(unittest.TestCase):
    def test_asks_the_suburb_box_first_then_wider(self):
        calls = []

        def fetch(layer, where, fields, box, geometry=True, distinct=False):
            calls.append((layer, round(box[2] - box[0], 4), distinct))
            wide = (box[2] - box[0]) > 0.05
            if layer == "address" and not distinct and wide:
                return MAIN_RD
            return []

        g = VicmapGeocoder(fetch=fetch, workers=1, log=lambda m: None)
        site = lower_plenty()
        res, asked = g.resolve([site])
        self.assertEqual(res["k"]["geocoded"], "address")
        self.assertEqual(asked, {"k"})
        address_boxes = [c[1] for c in calls if c[0] == "address" and not c[2]]
        self.assertLess(address_boxes[0], address_boxes[-1])  # tight first, wide second

    def test_a_failed_query_is_not_an_answer(self):
        def fetch(*a, **k):
            raise geocode.VicmapError("504")
        g = VicmapGeocoder(fetch=fetch, workers=1, log=lambda m: None)
        res, asked = g.resolve([lower_plenty()])
        self.assertEqual((res, asked), ({}, set()))
        self.assertGreater(g.errors, 0)

    def test_an_address_on_a_road_the_register_files_under_another_name(self):
        # Cranbourne Park SC: "125 High St". The register has 125 South Gippsland Highway.
        hwy = seg("SOUTH GIPPSLAND", "HIGHWAY", "CRANBOURNE", 1, 2, [(-38.10, 145.283), (-38.105, 145.283)])
        hwy2 = seg("SOUTH GIPPSLAND", "HIGHWAY", "CRANBOURNE", 2, 3, [(-38.105, 145.283), (-38.11, 145.283)])
        for h in (hwy, hwy2):
            h["attributes"].update({"road_name_1": "HIGH", "road_type_1": "STREET"})
        point = addr(125, None, "SOUTH GIPPSLAND", "HIGHWAY", "CRANBOURNE", "3977", -38.10772, 145.28285)

        def fetch(layer, where, fields, box, geometry=True, distinct=False):
            if layer == "road":
                return [hwy, hwy2]
            return [point] if "'SOUTH GIPPSLAND'" in where else []

        site = Site.build("k", "Kmart Cranbourne", "Cranbourne Park SC, 125 High St", "Cranbourne", "3977", AREAS)
        res, _ = VicmapGeocoder(fetch=fetch, workers=1, log=lambda m: None).resolve([site])
        self.assertEqual((res["k"]["geocoded"], res["k"]["via"]), ("address", "vicmap-address"))
        self.assertIn("125 SOUTH GIPPSLAND HIGHWAY", res["k"]["matched"])
        self.assertIn("High Street is South Gippsland Highway in the address register", res["k"]["matched"])

    def test_a_side_street_that_shares_a_highways_name_does_not_rename_the_highway(self):
        # Chadstone SC, 1341 Dandenong Rd. The road network lists Dandenong Road
        # as an alias on Atkinson Street (a slip lane); an early version took
        # that as "Dandenong Road is Atkinson Street" and moved eight shops.
        main = [seg("DANDENONG", "ROAD", "KEYSBOROUGH", i, i + 1, [(-38.0, 145.15 + i * 0.002), (-38.0, 145.152 + i * 0.002)]) for i in range(4)]
        slip = seg("ATKINSON", "STREET", "KEYSBOROUGH", 12, 13, [(-38.0, 145.16), (-38.001, 145.16)], alias="DANDENONG")
        asked_for = []

        def fetch(layer, where, fields, box, geometry=True, distinct=False):
            asked_for.append(where)
            if layer == "road":
                return main + [slip]
            return [addr(1501, 1505, "DANDENONG", "ROAD", "OAKLEIGH", "3166", -38.02, 145.19)] if not distinct else []

        site = Site.build("k", "Coles Chadstone", "1341 Dandenong Road", "Keysborough", "3173", AREAS)
        res, _ = VicmapGeocoder(fetch=fetch, workers=1, log=lambda m: None).resolve([site])
        self.assertFalse(any("ATKINSON" in w for w in asked_for))
        self.assertNotIn("Atkinson", res["k"]["matched"])
        self.assertEqual(site.parsed.road.name, "DANDENONG")

    def test_more_rows_than_can_be_fetched_is_a_failure_not_a_partial_answer(self):
        class Endless:
            def post(self, *a, **k):
                r = mock.Mock()
                r.json.return_value = {"features": [addr(1, None, "MAIN", "ROAD", "X", "3000", -37.7, 145.1)], "exceededTransferLimit": True}
                return r
        with self.assertRaises(geocode.VicmapError):
            geocode.arcgis_query("http://example.invalid", "1=1", "*", session=Endless())

    def test_a_suburb_too_dense_for_whole_roads_is_asked_about_one_site_at_a_time(self):
        wheres = []

        def fetch(layer, where, fields, box, geometry=True, distinct=False):
            wheres.append(where)
            if layer == "address" and "house_number_1<=" not in where and not distinct:
                raise geocode.VicmapError("Cannot perform query")   # what the CBD answers
            return MAIN_RD if layer == "address" and not distinct else []

        g = VicmapGeocoder(fetch=fetch, workers=1, log=lambda m: None)
        res, asked = g.resolve([lower_plenty()])
        self.assertEqual(res["k"]["geocoded"], "address")
        self.assertEqual(asked, {"k"})
        self.assertTrue(any("house_number_1<=89 AND (house_number_1>=5 OR house_number_2>=5)" in w for w in wheres))

    def test_a_street_guess_is_not_kept_when_the_address_question_failed(self):
        def fetch(layer, where, fields, box, geometry=True, distinct=False):
            if layer == "address":
                raise geocode.VicmapError("504")
            return [seg("MAIN", "ROAD", "LOWER PLENTY", 1, 2, [(-37.727, 145.11), (-37.726, 145.115)])]

        g = VicmapGeocoder(fetch=fetch, workers=1, log=lambda m: None)
        self.assertEqual(g.resolve([lower_plenty()]), ({}, set()))

    def test_out_of_time_asks_nothing_more(self):
        g = VicmapGeocoder(fetch=lambda *a, **k: self.fail("asked after the deadline"), workers=1, deadline=0, log=lambda m: None)
        self.assertEqual(g.resolve([lower_plenty()]), ({}, set()))


# ---------------------------------------------------------------------------
# The ladder around the register, and the cache
# ---------------------------------------------------------------------------
class FakeVicmap:
    def __init__(self, results, asked=None):
        self.results, self.asked_keys = results, asked
        self.queries = self.errors = 0

    def resolve(self, sites):
        keys = {s.key for s in sites}
        return ({k: v for k, v in self.results.items() if k in keys},
                keys if self.asked_keys is None else self.asked_keys & keys)


NOW = datetime(2026, 12, 4, 9, 0)
CW = {"name": "Chemist Warehouse - Lower Plenty", "address": "Retail 1 45 to 49 Main Road", "suburb": "Lower Plenty", "postcode": "3093"}
CW_KEY = scrape._client_cache_key(CW)
OLD_PADDOCK = {"lat": -37.7388437, "lng": 145.116224, "geocoded": "suburb-fallback"}
NEW_PIN = geocode.make_result(-37.728229, 145.11096, "address", "vicmap-address", "45 MAIN ROAD LOWER PLENTY 3093", "Main Road", "LOWER PLENTY", "3093")


class Ladder(unittest.TestCase):
    def setUp(self):
        for target, value in ((("melbourne_now",), NOW),):
            p = mock.patch.object(scrape, target[0], return_value=value)
            p.start()
            self.addCleanup(p.stop)
        self.osm = mock.patch.object(scrape, "nominatim", return_value=None)
        self.osm_mock = self.osm.start()
        self.addCleanup(self.osm.stop)

    def locate(self, cache, vicmap, client=CW, **kw):
        return scrape.locate_sites([(client, scrape._client_cache_key(client))], cache, AREAS, vicmap=vicmap, **kw)

    def test_pins_placed_by_the_old_search_are_looked_up_again(self):
        self.assertTrue(scrape._pin_needs_lookup(OLD_PADDOCK))
        self.assertTrue(scrape._pin_needs_lookup({"lat": -37.7, "lng": 145.1, "geocoded": "address"}))
        self.assertTrue(scrape._pin_needs_lookup(None))
        self.assertFalse(scrape._pin_needs_lookup({**NEW_PIN, "at": "2026-12-04"}))
        # anything short of the building is retried monthly
        street = geocode.make_result(-37.7, 145.1, "street", "vicmap-street", "on Main Road")
        self.assertFalse(scrape._pin_needs_lookup({**street, "at": "2026-11-20"}))
        self.assertTrue(scrape._pin_needs_lookup({**street, "at": "2026-11-01"}))

    def test_a_corrected_pin_remembers_where_it_was(self):
        cache = {CW_KEY: dict(OLD_PADDOCK)}
        stats = self.locate(cache, FakeVicmap({CW_KEY: NEW_PIN}))
        entry = cache[CW_KEY]
        self.assertEqual((entry["geocoded"], entry["v"], entry["at"]), ("address", geocode.GEOCODER_VERSION, "2026-12-04"))
        self.assertEqual(entry["was"]["lat"], OLD_PADDOCK["lat"])
        self.assertEqual((stats["address"], stats["moved"]), (1, 1))
        self.osm_mock.assert_not_called()  # the register answered: no need for a second opinion

    def test_a_pin_that_barely_moved_carries_no_baggage(self):
        cache = {CW_KEY: {"lat": -37.7280, "lng": 145.1110, "geocoded": "address"}}
        self.locate(cache, FakeVicmap({CW_KEY: NEW_PIN}))
        self.assertNotIn("was", cache[CW_KEY])

    def test_street_level_from_the_register_can_be_bettered_by_openstreetmap(self):
        street = geocode.make_result(-37.73, 145.112, "street", "vicmap-street", "on Main Road, LOWER PLENTY")
        self.osm_mock.return_value = {"lat": "-37.7282", "lon": "145.1110", "class": "shop", "type": "chemist",
                                      "name": "Chemist Warehouse", "address": {"road": "Main Road", "suburb": "Lower Plenty", "postcode": "3093"}}
        cache = {}
        self.locate(cache, FakeVicmap({CW_KEY: street}))
        self.assertEqual((cache[CW_KEY]["geocoded"], cache[CW_KEY]["via"]), ("address", "osm"))

    def test_the_pin_leads_were_raised_from_is_remembered_through_every_step(self):
        # Run 1: the register only knows the street, and OpenStreetMap is out of
        # lookups. Run 2: OpenStreetMap finds the shop. The position to replay is
        # the paddock the live map used, not the street midpoint in between.
        street = geocode.make_result(-37.73, 145.112, "street", "vicmap-street", "on Main Road, LOWER PLENTY")
        cache = {CW_KEY: dict(OLD_PADDOCK)}
        self.locate(cache, FakeVicmap({CW_KEY: street}), osm_budget=0)
        self.assertEqual((cache[CW_KEY]["pending"], cache[CW_KEY]["was"]["lat"]), ("osm", OLD_PADDOCK["lat"]))
        self.osm_mock.return_value = {"lat": "-37.7282", "lon": "145.1110", "class": "shop", "type": "chemist",
                                      "name": "Chemist Warehouse", "address": {"road": "Main Road", "suburb": "Lower Plenty", "postcode": "3093"}}
        stats = self.locate(cache, FakeVicmap({}))
        self.assertEqual((cache[CW_KEY]["geocoded"], cache[CW_KEY]["was"]["lat"]), ("address", OLD_PADDOCK["lat"]))
        self.assertEqual(stats["moved"], 1)

    def test_a_slow_search_stops_at_its_time_limit(self):
        clients = [{**CW, "name": f"Shop {i}"} for i in range(5)]
        cache = {}
        stats = scrape.locate_sites([(c, scrape._client_cache_key(c)) for c in clients], cache, AREAS,
                                    vicmap=FakeVicmap({}), osm_time_s=0)
        self.osm_mock.assert_not_called()
        self.assertEqual(stats["deferred"], 5)
        self.assertTrue(all(v.get("pending") == "osm" for v in cache.values()))

    def test_openstreetmap_returning_only_the_suburb_is_not_a_pin(self):
        self.osm_mock.return_value = {"lat": "-37.7388", "lon": "145.1162", "class": "boundary", "type": "administrative",
                                      "addresstype": "suburb", "address": {"suburb": "Lower Plenty"}}
        cache = {}
        stats = self.locate(cache, FakeVicmap({}))
        self.assertEqual(cache[CW_KEY]["geocoded"], "suburb-fallback")
        self.assertIn("centre of Lower Plenty", cache[CW_KEY]["matched"])
        self.assertEqual(stats["suburb"], 1)

    def test_a_search_that_could_not_be_made_is_not_a_no(self):
        # The old ladder wrote a site off as "unlocated" when the search timed out.
        self.osm_mock.side_effect = scrape.OsmUnavailable("timeout")
        cache = {CW_KEY: dict(OLD_PADDOCK)}
        stats = self.locate(cache, FakeVicmap({}))
        self.assertEqual((cache[CW_KEY]["pending"], cache[CW_KEY]["lat"]), ("osm", OLD_PADDOCK["lat"]))
        self.assertEqual((stats["deferred"], stats["suburb"], stats["unlocated"]), (1, 0, 0))

    def test_an_answer_that_cannot_be_read_does_not_stop_the_run(self):
        self.osm_mock.return_value = ["not", "a", "hit"]
        cache = {CW_KEY: dict(OLD_PADDOCK)}
        with mock.patch.object(scrape, "_classify_nominatim", side_effect=AttributeError("boom")):
            stats = self.locate(cache, FakeVicmap({}))
        self.assertEqual((cache[CW_KEY]["pending"], cache[CW_KEY]["lat"]), ("osm", OLD_PADDOCK["lat"]))
        self.assertEqual(stats["deferred"], 1)

    def test_a_dead_search_is_given_up_on_for_the_run(self):
        self.osm_mock.side_effect = scrape.OsmUnavailable("timeout")
        clients = [{**CW, "name": f"Shop {i}"} for i in range(8)]
        cache = {}
        scrape.locate_sites([(c, scrape._client_cache_key(c)) for c in clients], cache, AREAS, vicmap=FakeVicmap({}))
        self.assertEqual(self.osm_mock.call_count, 3)                 # three in a row, then stop asking
        self.assertTrue(all(v.get("pending") == "osm" for v in cache.values()))

    def test_a_business_found_by_name_must_be_on_the_road_the_address_names(self):
        site = lower_plenty("Main Road")                              # street known, number not
        on_main = {"lat": "-37.7282", "lon": "145.1110", "class": "shop", "type": "chemist", "name": "Chemist Warehouse",
                   "address": {"road": "Main Road", "suburb": "Lower Plenty", "postcode": "3093"}}
        elsewhere = {**on_main, "address": {"road": "Para Road", "suburb": "Lower Plenty", "postcode": "3093"}}
        self.assertEqual(scrape._classify_nominatim(on_main, site, "name")["geocoded"], "address")
        self.assertIsNone(scrape._classify_nominatim(elsewhere, site, "name"))
        # with no road in the address at all, the named premises is all there is to go on
        self.assertIsNotNone(scrape._classify_nominatim(elsewhere, lower_plenty("Shop 2, Plaza"), "name"))

    def test_a_business_found_by_name_must_be_that_business_in_that_suburb(self):
        site = lower_plenty("Main Road")
        hit = lambda name, suburb="Lower Plenty", postcode="3093": {  # noqa: E731
            "lat": "-37.7282", "lon": "145.1110", "class": "shop", "type": "chemist", "name": name,
            "address": {"road": "Main Road", "suburb": suburb, "postcode": postcode}}
        self.assertIsNotNone(scrape._classify_nominatim(hit("Chemist Warehouse Lower Plenty"), site, "name"))
        self.assertIsNone(scrape._classify_nominatim(hit("Priceline Pharmacy"), site, "name"))
        # Wallan's IGA is not the Wandong IGA further up the same road
        self.assertIsNone(scrape._classify_nominatim(hit("Chemist Warehouse", "Montmorency", "3094"), site, "name"))
        # the register files some shops under the neighbouring name: the postcode still ties them down
        self.assertIsNotNone(scrape._classify_nominatim(hit("Chemist Warehouse", "Viewbank", "3093"), site, "name"))
        # a nameless hit was not found by name
        self.assertIsNone(scrape._classify_nominatim(hit(""), site, "name"))

    def test_two_stores_of_the_brand_in_the_suburb_is_a_choice_not_an_answer(self):
        # "Liquorland Ringwood", address "Ringwood, 3134": one run found the Seymour
        # Street store, the next the Maroondah Highway one.
        site = lower_plenty("Lower Plenty, 3093")
        store = lambda lat, road: {"lat": str(lat), "lon": "145.1110", "class": "shop", "type": "chemist",  # noqa: E731
                                   "name": "Chemist Warehouse", "address": {"road": road, "suburb": "Lower Plenty", "postcode": "3093"}}
        one = scrape._one_of_several([store(-37.7282, "Main Road")], site)
        self.assertEqual(one["geocoded"], "address")
        # the same shop mapped twice (a point and a building outline) is still one shop
        twice = scrape._one_of_several([store(-37.7282, "Main Road"), store(-37.7283, "Main Road")], site)
        self.assertEqual(twice["geocoded"], "address")
        two = scrape._one_of_several([store(-37.7282, "Main Road"), store(-37.7400, "Para Road")], site)
        self.assertEqual((two["geocoded"], two["via"]), ("street", "osm-street"))
        self.assertIn("one of 2 in the suburb", two["matched"])
        # a second store that is not in this suburb does not make a choice
        far = {**store(-37.7400, "Para Road"), "address": {"road": "Para Road", "suburb": "Montmorency", "postcode": "3094"}}
        self.assertEqual(scrape._one_of_several([store(-37.7282, "Main Road"), far], site)["geocoded"], "address")
        self.assertIsNone(scrape._one_of_several([], site))

    def test_a_name_hit_for_an_address_nobody_could_read_is_only_approximate(self):
        site = lower_plenty("36 to 38 Eaton Mall")                    # a numbered address the parser cannot place
        self.assertEqual(site.parsed.kind, "empty")
        hit = {"lat": "-37.7282", "lon": "145.1110", "class": "shop", "type": "chemist", "name": "Chemist Warehouse",
               "address": {"road": "Para Road", "suburb": "Lower Plenty", "postcode": "3093"}}
        res = scrape._classify_nominatim(hit, site, "name")
        self.assertEqual(res["geocoded"], "street")
        self.assertIn("could not be read", res["matched"])
        # "Ringwood, 3134" as the whole address is not a number nobody could read
        self.assertEqual(scrape._classify_nominatim(hit, lower_plenty("Lower Plenty, 3093"), "name")["geocoded"], "address")

    def test_an_address_search_that_lands_on_another_building_only_gives_the_street(self):
        site = lower_plenty()                                         # 45 to 49 Main Road
        hit = lambda number, road="Main Road", name="": {  # noqa: E731
            "lat": "-37.7282", "lon": "145.1110", "class": "shop", "type": "supermarket", "name": name,
            "address": {"house_number": number, "road": road, "suburb": "Lower Plenty", "postcode": "3093"}}
        self.assertEqual(scrape._classify_nominatim(hit("45"), site)["geocoded"], "address")
        self.assertEqual(scrape._classify_nominatim(hit("41-47"), site)["geocoded"], "address")
        self.assertEqual(scrape._classify_nominatim(hit("312"), site)["geocoded"], "street")
        self.assertEqual(scrape._classify_nominatim(hit(""), site)["geocoded"], "street")
        self.assertIsNone(scrape._classify_nominatim(hit("45", "Para Road"), site))
        # a road with two names: the same number AND the same business is enough
        self.assertIsNone(scrape._classify_nominatim(hit("45-49", "Para Road", "Aldi"), site))
        self.assertEqual(scrape._classify_nominatim(hit("45-49", "Para Road", "Chemist Warehouse"), site)["geocoded"], "address")
        # a road searched for on its own is only ever the road
        self.assertEqual(scrape._classify_nominatim(hit("45"), lower_plenty("Main Road"), "street")["geocoded"], "street")

    def test_compass_words_and_bare_road_names_are_the_same_road(self):
        self.assertTrue(scrape._same_road(lower_plenty("3895 Gippsland Highway"), "South Gippsland Highway"))
        self.assertTrue(scrape._same_road(lower_plenty("Tenancy 1, 2 Lakeside Link"), "Lakeside Link"))
        self.assertFalse(scrape._same_road(lower_plenty("2 Lakeside Link"), "Lakeside Boulevard"))
        self.assertFalse(scrape._same_road(lower_plenty("45 Main Road"), "Old Main Road"))

    def test_a_place_must_be_the_place_that_was_asked_for(self):
        def site(address, name="McDonalds Lower Plenty"):
            return Site.build("k", name, address, "Lower Plenty", "3093", AREAS)
        hit = lambda name: {"lat": "-37.7282", "lon": "145.1110", "class": "shop", "type": "mall", "name": name,  # noqa: E731
                            "address": {"road": "Para Road", "suburb": "Lower Plenty", "postcode": "3093"}}
        centre = site("Shop 12, Lower Plenty Plaza Shopping Centre")
        # whatever road OpenStreetMap files the centre on, it is the centre
        self.assertEqual(scrape._classify_nominatim(hit("Lower Plenty Plaza"), centre, "place")["geocoded"], "address")
        self.assertIsNone(scrape._classify_nominatim(hit("Lower Plenty Primary School"), centre, "place"))
        self.assertIsNone(scrape._classify_nominatim(hit("BP One Stop - Warrnambool"), site("BP Warrnambool, 10691 Princes Hwy"), "place"))
        self.assertIsNone(scrape._classify_nominatim(hit("War Memorial"), site("Cnr Victoria Cross Parade, War"), "place"))
        self.assertTrue(scrape._is_the_place("Westfield Knox", "Knox City Shopping Centre"))
        self.assertTrue(scrape._is_the_place("Central Square SC", "Central Square Shopping Centre"))
        self.assertFalse(scrape._is_the_place("Terminal 2", "Quest Melbourne Airport"))

    def test_the_suburb_written_first_is_not_a_place_to_search_for(self):
        modes = lambda s: [m for _, m in scrape._osm_queries(s)]  # noqa: E731
        s = Site.build("k", "McDonalds Lower Plenty", "Lower Plenty, Main Rd", "Lower Plenty", "3093", AREAS)
        self.assertEqual(modes(s), ["name"])
        self.assertEqual(modes(lower_plenty()), ["address", "name"])
        self.assertEqual(modes(lower_plenty("Shop 4, Box Hill Central")), ["place", "name"])

    def test_a_site_with_no_suburb_or_postcode_is_only_pinned_by_a_name_that_says_where_it_is(self):
        def site(address, name=None):
            return Site.build("k", name or address, address, "", "", AREAS)
        def hit(name, number="", road="", suburb="", postcode=""):
            return {"lat": "-37.7282", "lon": "145.1110", "class": "shop", "type": "supermarket", "name": name,
                    "address": {"house_number": number, "road": road, "suburb": suburb, "postcode": postcode}}
        # a head office overseas: 439 King Street West, Toronto is not 439 King Street, West Melbourne
        toronto = site("439 King Street West, M5V 1K4, Ontario", "McCain Foods")
        self.assertEqual(scrape._osm_queries(toronto), [])
        self.assertIsNone(scrape._classify_nominatim(hit("", "439", "King Street", "West Melbourne", "3003"), toronto))
        # "Aldi Seville" says where it is; so does a shopping centre
        self.assertIsNotNone(scrape._classify_nominatim(hit("Aldi", "638", "Warburton Highway", "Seville", "3139"), site("Aldi Seville"), "place"))
        self.assertIsNotNone(scrape._classify_nominatim(hit("ALDI", "313", "Doncaster Road", "Balwyn North", "3104"), site("Aldi Balwyn"), "place"))
        self.assertIsNotNone(scrape._classify_nominatim(hit("Northland Shopping Centre", "50", "Murray Road", "Preston", "3072"),
                                                        site("Northland Shopping Centre"), "place"))
        # a head office row with only the brand for an address is not one particular branch
        self.assertIsNone(scrape._classify_nominatim(hit("Benetas Bateman House Day Centre", "99", "Osborne Street", "Williamstown", "3016"),
                                                     site("Benetas"), "place"))
        self.assertIsNone(scrape._classify_nominatim(hit("Aldi", "638", "Warburton Highway", "Seville", "3139"), site("Aldi"), "place"))
        self.assertIsNone(scrape._classify_nominatim(hit("Aldi", "1", "High Street", "Kew", "3101"), site("Aldi Seville"), "place"))

    def test_an_interstate_site_is_tied_down_by_its_own_suburb_or_postcode(self):
        albury = Site.build("k", "ALDI Stores - Albury", "617 - 621 Young Street", "Albury", "2640", AREAS)
        hit = lambda suburb, postcode: {"lat": "-36.08", "lon": "146.92", "class": "shop", "type": "supermarket", "name": "ALDI",  # noqa: E731
                                        "address": {"house_number": "617-621", "road": "Young Street", "suburb": suburb, "postcode": postcode}}
        self.assertEqual(scrape._classify_nominatim(hit("Albury", "2640"), albury)["geocoded"], "address")
        self.assertIsNone(scrape._classify_nominatim(hit("Dingley Village", "3172"), albury))

    def test_a_hit_in_the_wrong_part_of_the_state_is_refused(self):
        site = lower_plenty()
        hit = {"lat": "-38.15", "lon": "144.36", "class": "shop", "type": "chemist", "address": {"postcode": "3220"}}
        self.assertIsNone(scrape._classify_nominatim(hit, site))

    def test_a_site_the_register_was_never_asked_about_keeps_its_old_pin(self):
        cache = {CW_KEY: dict(OLD_PADDOCK)}
        stats = self.locate(cache, FakeVicmap({}, asked=set()))
        self.assertEqual(cache[CW_KEY], OLD_PADDOCK)
        self.assertEqual(stats["deferred"], 1)
        self.osm_mock.assert_not_called()

    def test_out_of_openstreetmap_lookups_parks_the_site_for_next_run(self):
        street = geocode.make_result(-37.73, 145.112, "street", "vicmap-street", "on Main Road, LOWER PLENTY")
        cache = {}
        self.locate(cache, FakeVicmap({CW_KEY: street}), osm_budget=0)
        self.assertEqual((cache[CW_KEY]["pending"], cache[CW_KEY]["geocoded"]), ("osm", "street"))
        self.assertTrue(scrape._pin_needs_lookup(cache[CW_KEY]))
        # next run: straight to OpenStreetMap, the register is not asked again
        vic = FakeVicmap({})
        vic.resolve = mock.Mock(return_value=({}, set()))
        self.locate(cache, vic)
        self.assertEqual(vic.resolve.call_args[0][0], [])
        self.assertNotIn("pending", cache[CW_KEY])
        self.assertEqual(cache[CW_KEY]["geocoded"], "street")

    def test_nothing_to_go_on_is_unlocated_not_a_guess(self):
        client = {"name": "Mystery Pty Ltd", "address": "", "suburb": "", "postcode": ""}
        cache = {}
        with mock.patch.object(scrape, "geocode_suburb", return_value=None):
            stats = self.locate(cache, FakeVicmap({}), client=client)
        self.assertTrue(cache[scrape._client_cache_key(client)]["unlocated"])
        self.assertEqual(stats["unlocated"], 1)

    def test_a_blank_suburb_is_filled_from_the_register(self):
        c = scrape._apply_pin({"name": "X", "address": "440 Docklands Dr, Docklands VIC 3008", "suburb": "", "postcode": ""},
                              geocode.make_result(-37.81, 144.94, "address", "vicmap-address", "440 DOCKLANDS DRIVE", "Docklands Drive", "DOCKLANDS", "3008"))
        self.assertEqual((c["suburb"], c["postcode"], c["road"]), ("Docklands", "3008", "Docklands Drive"))


# ---------------------------------------------------------------------------
# What a pin is allowed to prove
# ---------------------------------------------------------------------------
ZONE = [[-37.75, 145.10], [-37.75, 145.13], [-37.734, 145.13], [-37.734, 145.10]]  # INCD-139645-W, roughly
OUTAGE = {"incident_id": "INCD-139645-W", "network": "Ausnet", "polygon": ZONE, "suburb": "Lower Plenty", "street": "",
          "start_display": "Tue 8 Dec, 9:00 AM", "end_display": "4:00 PM", "start_iso": "2026-12-08T09:00:00+10:00",
          "end_iso": "2026-12-08T16:00:00+10:00", "status": "Scheduled", "duration_hours": 7.0, "customers": 189,
          "towns": [{"name": "LOWER PLENTY", "postcode": "3093", "customers": 189}]}


def client(lat, lng, pin="address", **extra):
    return {**CW, "lat": lat, "lng": lng, "geocoded": pin, "client_id": "org1", **extra}


def match(c):
    return scrape.match_clients_to_outages([c], [], [], [OUTAGE])


class PinPrecision(unittest.TestCase):
    def test_the_real_shop_is_outside_the_outage(self):
        self.assertEqual(match(client(-37.728229, 145.11096)), [])

    def test_a_building_inside_the_zone_is_definite(self):
        rows = match(client(-37.740, 145.115))
        self.assertEqual(rows[0]["definite"][0]["_match"], "in-zone")

    def test_a_suburb_centre_pin_in_the_zone_is_only_a_flagged_possible(self):
        rows = match(client(-37.7388437, 145.116224, "suburb-fallback"))
        self.assertEqual(rows[0]["definite"], [])
        rec = rows[0]["possible"][0]
        self.assertEqual((rec["_approx"], rec["_soft"]), ("suburb", True))
        # ...and it never becomes a lead, nor closes one
        self.assertEqual(nexy_leads.prepare_opportunities(rows, 6.0, None), [])

    def test_a_street_level_pin_in_the_zone_is_possible_not_definite(self):
        rows = match(client(-37.740, 145.115, "street"))
        self.assertEqual(rows[0]["definite"], [])
        rec = rows[0]["possible"][0]
        self.assertEqual(rec["_approx"], "street")
        self.assertNotIn("_soft", rec)

    def test_near_the_boundary_means_nothing_for_a_loose_pin(self):
        beside = (-37.7335, 145.115)  # about 55 m outside the northern edge
        self.assertEqual(len(match(client(*beside))[0]["possible"]), 1)
        self.assertEqual(match(client(*beside, "street")), [])
        self.assertEqual(match(client(*beside, "suburb-fallback")), [])

    def test_a_corrected_pin_withdraws_the_match_its_old_position_made(self):
        was = {"lat": -37.7388437, "lng": 145.116224, "at": "2026-12-04", "pin": "suburb-fallback"}
        rows = match(client(-37.728229, 145.11096, was=was))
        self.assertEqual(rows[0]["definite"], [])
        rec = rows[0]["possible"][0]
        self.assertTrue(rec["_moved"] and rec["_rejected"])
        opps = nexy_leads.prepare_opportunities(rows, 6.0, None)
        self.assertEqual(len(opps), 1)
        self.assertTrue(opps[0]["_retraction"])                       # closes the lead the paddock pin opened
        self.assertEqual(opps[0]["externalId"], "org1::INCD-139645-W")
        self.assertIn("cancel", opps[0]["outageStatus"].lower())
        # and once the lead is closed the site drops off the affected list
        self.assertEqual(verify.strip_rejected(rows), [])

    def test_a_corrected_pin_just_outside_the_boundary_is_left_to_ausnets_street_search(self):
        was = {"lat": -37.7388437, "lng": 145.116224, "at": "2026-12-04"}
        near = (-37.7328, 145.115)                                        # about 130 m north of the boundary
        rows = match(client(*near, was=was))
        rec = rows[0]["possible"][0]
        self.assertTrue(rec["_needs_street"] and rec["_moved"])
        self.assertNotIn("_rejected", rec)
        self.assertTrue(100 < rec["_distance_m"] <= scrape.KEEP_LEAD_METRES)

    def test_a_cancelled_outage_still_closes_the_lead_of_a_site_on_an_approximate_pin(self):
        rows = match(client(-37.7388437, 145.116224, "suburb-fallback"))
        rows[0]["possible"][0]["status"] = "Cancelled"
        opps = nexy_leads.prepare_opportunities(rows, 6.0, None)
        self.assertEqual(len(opps), 1)
        self.assertTrue(opps[0]["_cancelled_only"])

    def test_a_corrected_pin_still_inside_the_zone_withdraws_nothing(self):
        was = {"lat": -37.7388437, "lng": 145.116224, "at": "2026-12-04"}
        rows = match(client(-37.740, 145.115, was=was))
        self.assertEqual(len(rows[0]["definite"]), 1)
        self.assertEqual(rows[0]["possible"], [])

    def test_a_street_name_match_does_not_depend_on_the_pin(self):
        jemena = [{"suburb": "LOWER PLENTY", "street": "Main Road", "start_dt": datetime(2026, 12, 8, 9), "end_dt": datetime(2026, 12, 8, 16),
                   "start_display": "Tue 8 Dec, 9:00 AM", "end_display": "4:00 PM", "status": "Scheduled"}]
        for pin in ("address", "street", "suburb-fallback"):
            rows = scrape.match_clients_to_outages([client(-37.9, 145.5, pin, road="Main Road")], [], jemena, [])
            self.assertEqual(len(rows[0]["definite"]), 1, pin)


class VerifyWithTheRegister(unittest.TestCase):
    class Search:
        answers: dict = {}

        def __init__(self):
            self.calls = self.errors = 0
        key = staticmethod(verify.StreetSearch.key)

        def lookup_many(self, pairs):
            return {self.key(s, b): self.answers.get(self.key(s, b), []) for s, b in pairs}

    def run_verify(self, rows, answers=None):
        self.Search.answers = answers or {}
        with mock.patch.object(verify, "StreetSearch", self.Search):
            return verify.verify_ausnet_matches(rows, [OUTAGE])

    def test_the_registers_locality_passes_the_town_gate(self):
        c = client(-37.740, 145.115, suburb="Montmorency", postcode="3094", locality="LOWER PLENTY", reg_postcode="3093")
        rows = match(c)
        self.run_verify(rows)
        self.assertNotIn("_rejected", rows[0]["definite"][0])

    def test_ausnet_confirming_the_street_lifts_an_approximate_pin_to_definite(self):
        rows = match(client(-37.740, 145.115, "street", address="Main Road", road="Main Road"))
        self.run_verify(rows, {"MAIN ROAD|LOWER PLENTY": ["INCD-139645-W"]})
        rec = rows[0]["definite"][0]
        self.assertEqual(rec["_verified"], "street")
        self.assertNotIn("_approx", rec)

    def test_ausnet_not_listing_the_street_is_a_firm_no_even_for_a_suburb_pin(self):
        rows = match(client(-37.7388437, 145.116224, "suburb-fallback", road="Main Road"))
        self.run_verify(rows, {"MAIN ROAD|LOWER PLENTY": ["INCD-OTHER"]})
        rec = rows[0]["possible"][0]
        self.assertIn("_rejected", rec)
        self.assertNotIn("_soft", rec)  # firm: an earlier lead for it is closed

    def test_a_withdrawn_match_is_left_alone(self):
        was = {"lat": -37.7388437, "lng": 145.116224, "at": "2026-12-04"}
        rows = match(client(-37.728229, 145.11096, was=was))
        stats = self.run_verify(rows)
        self.assertTrue(rows[0]["possible"][0]["_moved"])
        self.assertEqual(stats["rejected"], 0)

    def near_boundary(self, **extra):
        was = {"lat": -37.7388437, "lng": 145.116224, "at": "2026-12-04"}
        return match(client(-37.7328, 145.115, was=was, **extra))            # corrected pin, 130 m outside

    def test_a_lead_survives_a_corrected_pin_when_ausnet_lists_the_street(self):
        rows = self.near_boundary(address="45 Main Road", road="Main Road")
        self.run_verify(rows, {"MAIN ROAD|LOWER PLENTY": ["INCD-139645-W"]})
        self.assertEqual(rows[0]["definite"], [])                            # kept alive, never promoted
        rec = rows[0]["possible"][0]
        self.assertEqual(rec["_verified"], "street")
        self.assertIn("outside the boundary", rec["street"])
        self.assertNotIn("_rejected", rec)
        self.assertFalse(nexy_leads.prepare_opportunities(rows, 6.0, None)[0]["_retraction"])

    def test_and_is_closed_when_ausnet_does_not_list_it_or_there_is_no_street_to_ask(self):
        rows = self.near_boundary(address="45 Main Road", road="Main Road")
        self.run_verify(rows, {"MAIN ROAD|LOWER PLENTY": ["INCD-OTHER"]})
        self.assertTrue(nexy_leads.prepare_opportunities(rows, 6.0, None)[0]["_retraction"])
        rows = self.near_boundary(address="Cnr Main Rd & Para Rd")
        self.run_verify(rows)
        self.assertTrue(nexy_leads.prepare_opportunities(rows, 6.0, None)[0]["_retraction"])

    def test_a_failed_street_search_closes_nothing(self):
        rows = self.near_boundary(address="45 Main Road", road="Main Road")
        self.run_verify(rows, {"MAIN ROAD|LOWER PLENTY": None})
        self.assertNotIn("_rejected", rows[0]["possible"][0])

    def test_which_street_is_asked_about(self):
        self.assertEqual(verify.site_street({"address": "12 Main Road"}), "Main Road")
        self.assertEqual(verify.site_street({"address": "Retail 1 45 to 49 Main Road", "road": "Main Road"}), "Main Road")
        self.assertEqual(verify.site_street({"address": "Cnr High St & Low St"}), "")
        self.assertEqual(verify.site_street({"address": "Shop 2", "road": "Mt Alexander Road"}), "")  # abbreviation risk


class SharedBuildings(unittest.TestCase):
    """With real pins, every tenant of a centre shares one point."""
    AT = {"lat": -37.728229, "lng": 145.11096}

    def crm(self, name, org, category="Retail"):
        return {"name": name, "brand": name, "source": "user", "crm_org_id": org, "category": category, **self.AT}

    def test_two_businesses_in_one_building_are_both_kept(self):
        kept = scrape.dedupe_clients([self.crm("Chemist Warehouse - Lower Plenty", "a"), self.crm("Priceline Lower Plenty", "b")])
        self.assertEqual(len(kept), 2)

    def test_two_crm_records_for_one_store_are_one_pin_that_remembers_both_ids(self):
        # One store entered twice would otherwise raise two leads for every outage.
        twins = [self.crm("Aldi Brunswick (service)", "org-c"), self.crm("ALDI Stores - Brunswick", "org-a"),
                 self.crm("ALDI Brunswick", "org-b")]
        kept = scrape.dedupe_clients(twins)
        self.assertEqual([(k["crm_org_id"], k["also_ids"]) for k in kept], [("org-a", ["org-b", "org-c"])])
        # the older record is kept whatever order the CRM lists them in
        again = scrape.dedupe_clients([self.crm("ALDI Brunswick", "org-b"), self.crm("ALDI Stores - Brunswick", "org-a")])
        self.assertEqual([k["crm_org_id"] for k in again], ["org-a"])

    def test_what_makes_two_records_the_same_store(self):
        same = lambda a, b, ca="Retail", cb="Retail": scrape._same_store(self.crm(a, "a", ca), self.crm(b, "b", cb))  # noqa: E731
        self.assertTrue(same("7-Eleven - Yallambie", "7-Eleven Yallambie"))
        self.assertTrue(same("7-Eleven Footscray", "7-Eleven Yarraville"))            # one servo, filed under two suburbs
        self.assertFalse(same("Chemist Warehouse - Lower Plenty", "Priceline Lower Plenty"))
        self.assertFalse(same("Northland Shopping Centre - Coles", "Northland Shopping Centre - Aldi"))
        self.assertFalse(same("Northland Shopping Centre", "Northland Shopping Centre - Coles", "Shopping centre", "Supermarket"))
        self.assertFalse(same("Amcal Pharmacy Preston", "Priceline Pharmacy Preston"))
        self.assertFalse(same("Coles", "Coles Express", "Supermarket", "Fuel"))
        # tenants are compared by their own names, not the centre's
        self.assertFalse(same("Northland Shopping Centre - Chemist Warehouse", "Northland Shopping Centre - My Chemist"))
        self.assertTrue(same("KFC in Keilor Shopping Centre", "KFC Keilor Downs", "", ""))
        # the centre itself is nobody's twin, whatever its category says
        self.assertFalse(same("Northland Shopping Centre", "Northland Medical Centre", "", "Medical"))
        self.assertTrue(same("ALDI Preston South Shopping Centre", "ALDI Stores - Preston South", "", "Supermarket"))

    def test_only_sites_pinned_on_their_building_can_be_called_the_same_store(self):
        north = {**self.crm("McDonalds Eastlink Northbound", "a", "Fast food"), "geocoded": "street"}
        south = {**self.crm("McDonalds Eastlink Southbound", "b", "Fast food"), "geocoded": "street"}
        self.assertEqual(len(scrape.dedupe_clients([north, south])), 2)

    def test_an_osm_copy_of_a_crm_site_still_folds_into_it(self):
        osm = {"name": "ALDI Lower Plenty", "brand": "ALDI", "source": "osm", "category": "Aldi", **self.AT}
        crm = {**self.crm("ALDI", "a", "Supermarket"), "contact_name": "Talia"}
        kept = scrape.dedupe_clients([osm, crm])
        self.assertEqual([k["source"] for k in kept], ["user"])

    def test_an_osm_copy_is_recognised_by_its_words_not_its_punctuation(self):
        crm = self.crm("McDonalds Preston II", "a", "Fast food")
        osm = {"name": "McDonald's Preston", "brand": "McDonald's", "source": "osm", "category": "McDonald's", **self.AT}
        self.assertEqual([k["source"] for k in scrape.dedupe_clients([osm, crm])], ["user"])
        other = {"name": "KFC Preston", "brand": "KFC", "source": "osm", "category": "KFC", **self.AT}
        self.assertEqual(len(scrape.dedupe_clients([other, crm])), 2)

    def test_an_osm_copy_of_the_same_brand_folds_a_little_further_out(self):
        crm = {**self.crm("Dan Murphy's BORONIA", "a", "Liquor"), "suburb": "BORONIA"}
        far = {"lat": self.AT["lat"] + 0.0008, "lng": self.AT["lng"]}                 # about 90 m north
        same = {"name": "Dan Murphy's Boronia", "brand": "Dan Murphy's", "source": "osm", "category": "Dan Murphy's", **far}
        self.assertEqual([k["source"] for k in scrape.dedupe_clients([same, crm])], ["user"])
        shell = self.crm("Shell Reddy Express Officer", "c", "Fuel")
        row = {"name": "Shell", "brand": "Shell", "source": "osm", "category": "Shell", **far}
        self.assertEqual([k["source"] for k in scrape.dedupe_clients([row, shell])], ["user"])
        # ...but a Coles Express in the car park is not the Coles
        coles = self.crm("Coles Express", "b", "Fuel")
        market = {"name": "Coles", "brand": "Coles", "source": "osm", "category": "Coles", **far}
        self.assertEqual(len(scrape.dedupe_clients([market, coles])), 2)
        # and a CRM site known only to the street is not near anything for sure
        loose = {**shell, "geocoded": "street"}
        self.assertEqual(len(scrape.dedupe_clients([row, loose])), 2)
        # and never two OpenStreetMap rows on their own
        twin = {**same, "lat": self.AT["lat"]}
        self.assertEqual(len(scrape.dedupe_clients([same, twin])), 2)

    def test_a_crm_name_does_not_pick_up_the_nearest_shopping_centre(self):
        mall = {"name": "Lower Plenty Shopping Centre", "category": "Shopping centre", "source": "osm", **self.AT}
        crm = {"name": "Chemist Warehouse - Lower Plenty", "suburb": "Lower Plenty", "source": "user", **self.AT}
        osm = {"name": "McDonald's", "suburb": "", "source": "osm", "category": "McDonald's", **self.AT}
        scrape.enrich_client_names([mall, crm, osm])
        self.assertEqual(crm["name"], "Chemist Warehouse - Lower Plenty")
        self.assertEqual(osm["name"], "McDonald's Lower Plenty Shopping Centre")


class HoldingLeadChanges(unittest.TestCase):
    """NEXY_HOLD_CHANGES: the roll-out brake. Existing leads carry on; nothing new opens, nothing closes."""

    class FakeNexy(nexy_leads.NexyClient):
        def __init__(self, existing):
            super().__init__()
            self.secret, self.dry_run, self.existing, self.pushed = "x", False, existing, []

        def statuses(self, ids):
            return {i: self.existing[i] for i in ids if i in self.existing}

        def push(self, payload):
            self.pushed.append(payload["externalId"])
            return {"leadId": "L-" + payload["externalId"], "status": "NEW"}

    def sync(self, affected, existing, hold):
        fake = self.FakeNexy(existing)
        fake.hold_changes = hold
        with mock.patch.object(nexy_leads, "NexyClient", return_value=fake):
            return nexy_leads.sync_to_nexy(affected), fake.pushed

    def rows(self):
        new_site = match(client(-37.740, 145.115, client_id="orgNEW"))                       # inside the zone, no lead yet
        old_site = match(client(-37.741, 145.116, client_id="orgOLD"))                       # inside the zone, lead exists
        was = {"lat": -37.7388437, "lng": 145.116224, "at": "2026-12-04"}
        moved = match(client(-37.728229, 145.11096, was=was, client_id="orgMOVED"))          # pin corrected, now outside
        return new_site + old_site + moved

    EXISTING = {"orgOLD::INCD-139645-W": {"exists": True, "status": "CONTACTED", "leadId": "L1"},
                "orgMOVED::INCD-139645-W": {"exists": True, "status": "NEW", "leadId": "L2"}}

    def test_held(self):
        summary, pushed = self.sync(self.rows(), self.EXISTING, hold=True)
        self.assertEqual(pushed, ["orgOLD::INCD-139645-W"])                                  # only the existing lead is refreshed
        self.assertEqual((summary["held_new"], summary["held_closures"], summary["created"], summary["retracted"]), (1, 1, 0, 0))

    def test_released(self):
        summary, pushed = self.sync(self.rows(), self.EXISTING, hold=False)
        self.assertEqual(sorted(pushed), ["orgMOVED::INCD-139645-W", "orgNEW::INCD-139645-W", "orgOLD::INCD-139645-W"])
        self.assertEqual((summary["held_new"], summary["held_closures"], summary["retracted"]), (0, 0, 1))


class OneLeadPerStore(unittest.TestCase):
    """A store that already has a lead under another id is carried on under it, not given a second lead."""
    FakeNexy = HoldingLeadChanges.FakeNexy
    KEY = "INCD-139645-W"

    def sync(self, affected, existing, hold=False):
        fake = self.FakeNexy(existing)
        fake.hold_changes = hold
        with mock.patch.object(nexy_leads, "NexyClient", return_value=fake):
            return nexy_leads.sync_to_nexy(affected), fake.pushed

    def site(self, cid, also=None):
        return match(client(-37.740, 145.115, client_id=cid, also_ids=also or []))

    def test_a_lead_raised_under_the_old_id_is_refreshed_not_duplicated(self):
        # Yesterday the lead was raised under the OpenStreetMap row "7-eleven-footscray".
        existing = {f"7-eleven-footscray::{self.KEY}": {"exists": True, "status": "CONTACTED", "leadId": "L7"}}
        summary, pushed = self.sync(self.site("orgA", ["7-eleven-footscray"]), existing)
        self.assertEqual(pushed, [f"7-eleven-footscray::{self.KEY}"])
        self.assertEqual((summary["created"], summary["updated"], summary["adopted"]), (0, 1, 1))
        self.assertEqual(summary["client_lead_ids"], {"orgA": "L7"})                  # the map pin opens that lead

    def test_carrying_a_lead_on_is_not_held_by_the_brake(self):
        existing = {f"7-eleven-footscray::{self.KEY}": {"exists": True, "status": "NEW", "leadId": "L7"}}
        summary, pushed = self.sync(self.site("orgA", ["7-eleven-footscray"]), existing, hold=True)
        self.assertEqual((pushed, summary["held_new"]), ([f"7-eleven-footscray::{self.KEY}"], 0))

    def test_its_own_lead_comes_first_and_an_open_one_before_a_closed_one(self):
        own = {f"orgA::{self.KEY}": {"exists": True, "status": "NEW", "leadId": "L1"},
               f"orgB::{self.KEY}": {"exists": True, "status": "CONTACTED", "leadId": "L2"}}
        self.assertEqual(self.sync(self.site("orgA", ["orgB"]), own)[1], [f"orgA::{self.KEY}"])
        twins = {f"orgB::{self.KEY}": {"exists": True, "status": "NOT_AFFECTED", "leadId": "L2"},
                 f"orgC::{self.KEY}": {"exists": True, "status": "CONTACTED", "leadId": "L3"}}
        self.assertEqual(self.sync(self.site("orgA", ["orgB", "orgC"]), twins)[1], [f"orgC::{self.KEY}"])

    def test_no_lead_anywhere_opens_one_under_its_own_id(self):
        summary, pushed = self.sync(self.site("orgA", ["orgB", "7-eleven-footscray"]), {})
        self.assertEqual((pushed, summary["adopted"]), ([f"orgA::{self.KEY}"], 0))

    def test_a_lead_the_rep_dismissed_under_the_old_id_stays_dismissed(self):
        existing = {f"7-eleven-footscray::{self.KEY}": {"exists": True, "status": "DISMISSED", "leadId": "L7"}}
        summary, pushed = self.sync(self.site("orgA", ["7-eleven-footscray"]), existing)
        self.assertEqual(summary["created"], 0)
        self.assertEqual(summary["not_affected_client_ids"], ["orgA"])

    def test_an_old_id_that_is_another_sites_own_id_today_is_left_to_that_site(self):
        # "woolworths-2" was this store yesterday; today the numbering has moved on and it is another store's id.
        existing = {f"woolworths-2::{self.KEY}": {"exists": True, "status": "NEW", "leadId": "L7"}}
        rows = self.site("orgA", ["woolworths-2"]) + self.site("woolworths-2")
        summary, pushed = self.sync(rows, existing)
        self.assertEqual(sorted(pushed), [f"orgA::{self.KEY}", f"woolworths-2::{self.KEY}"])
        self.assertEqual(summary["adopted"], 0)

    def test_when_the_crm_cannot_say_which_leads_exist_a_store_with_other_ids_waits(self):
        class Blind(self.FakeNexy):
            def statuses(self, ids):
                raise RuntimeError("CRM is down")
        fake = Blind({})
        with mock.patch.object(nexy_leads, "NexyClient", return_value=fake):
            summary = nexy_leads.sync_to_nexy(self.site("orgA", ["7-eleven-footscray"]) + self.site("orgPLAIN"))
        self.assertEqual(fake.pushed, [f"orgPLAIN::{self.KEY}"])                       # no other ids: pushed as always
        self.assertEqual(summary["skipped"], 1)

    def test_two_sites_pointing_at_one_lead_push_it_once(self):
        existing = {f"old-slug::{self.KEY}": {"exists": True, "status": "NEW", "leadId": "L7"}}
        rows = self.site("orgA", ["old-slug"]) + self.site("orgB", ["old-slug"])
        summary, pushed = self.sync(rows, existing)
        self.assertEqual(pushed, [f"old-slug::{self.KEY}"])
        self.assertEqual(summary["client_lead_ids"], {"orgA": "L7", "orgB": "L7"})

    def test_a_withdrawn_match_closes_the_lead_under_whichever_id_it_has(self):
        was = {"lat": -37.7388437, "lng": 145.116224, "at": "2026-12-04"}
        moved = match(client(-37.728229, 145.11096, was=was, client_id="orgA", also_ids=["old-slug"]))
        existing = {f"old-slug::{self.KEY}": {"exists": True, "status": "NEW", "leadId": "L7"}}
        summary, pushed = self.sync(moved, existing)
        self.assertEqual((pushed, summary["retracted"]), ([f"old-slug::{self.KEY}"], 1))


class LeadAliasTable(unittest.TestCase):
    def test_the_table_expires_on_its_own(self):
        table = {"until": "2027-01-04", "ids": {"orgA": ["7-eleven-footscray"]}}
        with mock.patch.object(scrape, "load_cache", return_value=table), \
                mock.patch.object(scrape, "melbourne_now", return_value=NOW):
            self.assertEqual(scrape.load_lead_aliases(), {"orgA": ["7-eleven-footscray"]})
        with mock.patch.object(scrape, "load_cache", return_value={**table, "until": "2026-12-01"}), \
                mock.patch.object(scrape, "melbourne_now", return_value=NOW):
            self.assertEqual(scrape.load_lead_aliases(), {})
        with mock.patch.object(scrape, "load_cache", return_value={}):
            self.assertEqual(scrape.load_lead_aliases(), {})


class AddressCheckReport(unittest.TestCase):
    def test_lists_only_the_sites_that_need_fixing(self):
        import csv
        import tempfile
        clients = [CW, {"name": "Shop", "address": "Shop 2, Plaza", "suburb": "Seaspray", "postcode": "3851", "crm_org_id": "org9"},
                   {"name": "Gone", "address": "", "suburb": "", "postcode": ""}]
        cache = {CW_KEY: {**NEW_PIN, "at": "2026-12-04"},
                 scrape._client_cache_key(clients[1]): geocode.make_result(-38.37, 147.19, "suburb-fallback", "suburb", "address not found; pinned on the centre of Seaspray"),
                 scrape._client_cache_key(clients[2]): {"unlocated": True, "at": "2026-12-04", "v": geocode.GEOCODER_VERSION}}
        with tempfile.TemporaryDirectory() as d:
            n = scrape.write_address_check(clients, cache, Path(d) / "check.csv")
            with open(Path(d) / "check.csv", encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
        self.assertEqual(n, 2)
        self.assertEqual([r["Pin"] for r in rows], ["Not on the map", "Suburb only"])
        self.assertEqual(rows[1]["CRM record id"], "org9")

    def test_a_pin_found_by_business_name_alone_is_called_approximate(self):
        import csv
        import tempfile
        a = {"name": "Liquorland Ringwood", "address": "Ringwood, 3134", "suburb": "Ringwood", "postcode": "3134"}
        b = {"name": "KFC Doreen", "address": "Activity Way", "suburb": "Doreen", "postcode": "3754"}
        cache = {scrape._client_cache_key(a): geocode.make_result(
                     -37.81, 145.23, "street", "osm-street",
                     "OpenStreetMap: Liquorland, Seymour Street, Ringwood, 3134 (one of 2 in the suburb; the address in the CRM does not say which)"),
                 scrape._client_cache_key(b): geocode.make_result(-37.6, 145.13, "street", "vicmap-street", "on Activity Way, DOREEN (no house number given)")}
        with tempfile.TemporaryDirectory() as d:
            scrape.write_address_check([a, b], cache, Path(d) / "check.csv")
            with open(Path(d) / "check.csv", encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
        self.assertEqual([(r["Site"], r["Pin"]) for r in rows], [("Liquorland Ringwood", "Approximate"), ("KFC Doreen", "Street only")])


if __name__ == "__main__":
    unittest.main()
