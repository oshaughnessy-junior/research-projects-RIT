"""Helpers for matching bilby-pipe calibration conventions."""


def correction_type_for_ifo(setting, ifo_name, parse_dict=None):
    """Resolve bilby-pipe's calibration correction type for one detector."""
    if setting is None or setting == "None":
        return "template" if ifo_name == "V1" else "data"

    if isinstance(setting, str):
        if setting in ("data", "template"):
            return setting
        if parse_dict is None:
            # Accept the compact CLI form H1:data,L1:data,V1:template as well as
            # bilby-pipe's optionally quoted {H1: data, ...} representation.
            pairs = setting.strip().strip("{}").split(",")
            try:
                setting = dict(tuple(part.strip().strip("\"'") for part in pair.split(":"))
                               for pair in pairs)
            except ValueError as exc:
                raise ValueError("Expected data, template, or IFO:convention pairs") from exc
        else:
            setting = parse_dict(setting)

    try:
        correction_type = setting[ifo_name]
    except (KeyError, TypeError) as exc:
        raise ValueError(
            f"No calibration correction type specified for {ifo_name}"
        ) from exc
    if correction_type not in ("data", "template"):
        raise ValueError(
            f"Invalid calibration correction type for {ifo_name}: {correction_type}"
        )
    return correction_type


def correction_types_for_ifos(setting, ifos):
    """Resolve and validate the envelope convention before constructing any draws."""
    return {ifo: correction_type_for_ifo(setting, ifo) for ifo in ifos}


def correction_types_argument(setting, ifos):
    """Serialize conventions as a single shell-safe command-line token."""
    resolved = correction_types_for_ifos(setting, ifos)
    return ",".join(f"{ifo}:{value}" for ifo, value in resolved.items())


def constant_calibration_detectors(text):
    """Detectors with both positive, finite Rimsky uncertainty settings."""
    import json
    import math
    import re

    def detectors(kind):
        key = f"spline-calibration-{kind}-uncertainty-dict"
        values = re.findall(rf"(?im)^[ \t]*{key}[ \t]*=[ \t]*(.*)$", text)
        if not values or values == ["None"]:
            return set()
        value, = values
        mapping = json.loads(value)
        if not isinstance(mapping, dict):
            raise ValueError(f"Expected a detector mapping for {key}")
        return {ifo for ifo, sigma in mapping.items()
                if type(sigma) in (int, float) and math.isfinite(sigma) and sigma > 0}

    return detectors("amplitude") & detectors("phase")


def dump_spline_priors(data, ifo):
    """Select just this detector's complete Bilby spline, never source priors."""
    nodes = getattr(ifo.calibration_model, "n_points", 0)
    keys = [f"recalib_{ifo.name}_{kind}_{i}"
            for kind in ("amplitude", "phase", "frequency") for i in range(nodes)]
    saved = getattr(data, "priors_dict", None)
    if not keys or not saved or not all(key in saved for key in keys):
        raise ValueError(f"Missing Bilby spline priors for {ifo.name}")
    return {key: saved[key] for key in keys}
