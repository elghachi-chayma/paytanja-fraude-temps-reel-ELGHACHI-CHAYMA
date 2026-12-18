
$f = "streaming\detection.py"

$txt = [System.IO.File]::ReadAllText($f)

$ancre = "from arret_propre import attendre_et_arreter_proprement"

$bloc = @'
if os.getenv("BONUS_REGLES") == "1":
    from regles_bonus import demarrer_regles_bonus
    demarrer_regles_bonus(spark, lambda: lire_transactions("latest").drop("fraude_injectee"),
                          BOOTSTRAP, CHECKPOINTS, KAFKA_SINK)
    print("Regles bonus actives : commercant_risque, voyage_impossible", flush=True)

'@

if ($txt.Contains("BONUS_REGLES")) {
    Write-Host "Deja branche : rien a faire"
}
elseif ($txt.Contains($ancre)) {
    $nouveauTexte = $txt.Replace($ancre, $bloc + $ancre)

    [System.IO.File]::WriteAllText(
        $f,
        $nouveauTexte,
        [System.Text.UTF8Encoding]::new($false)
    )

    Write-Host "OK : detection.py modifie"
}
else {
    Write-Host "ERREUR : ancre introuvable, rien n'a ete modifie"
}
