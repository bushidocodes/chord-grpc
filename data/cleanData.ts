import { XMLParser } from "fast-xml-parser";
import fs from "fs";

const COUNT_OF_USERS_IN_TINY_USERS = 100;

interface XMLGeneratedPerson {
  Id: string;
  Reputation: string;
  CreationDate: string;
  DisplayName: string;
  LastAccessDate: string;
  WebsiteUrl: string;
  Location: string;
  AboutMe: string;
  Views: string;
  UpVotes: string;
  DownVotes: string;
  ProfileImageUrl: string;
  AccountId: string;
}

// Convert a local Stack Exchange users.xml dump into JSON (#278).
//
// data/users.xml and data/users.json are gitignored local fixtures.
// Save the Stack Exchange Users XML (see the README license note) as
// data/users.xml, then run `pnpm run cleanData`. This writes
// data/users.json (the full dump) and data/tinyUsers.json (the first
// 100 users; the sample that is committed).
const parser = new XMLParser({
  ignoreAttributes: false,
  attributeNamePrefix: "",
});
const rawData = parser.parse(
  fs.readFileSync(`${import.meta.dirname}/users.xml`, "utf8"),
);

const result: Record<string | number, unknown> = {};
const tinyResult: Record<string | number, unknown> = {};
rawData.users.row
  .map((person: XMLGeneratedPerson) => ({
    id: parseInt(person.Id, 10),
    reputation: parseInt(person.Reputation, 10),
    creationDate: person.CreationDate,
    displayName: person.DisplayName,
    lastAccessDate: person.LastAccessDate,
    websiteUrl: person.WebsiteUrl,
    location: person.Location,
    aboutMe: person.AboutMe,
    views: parseInt(person.Views, 10),
    upVotes: parseInt(person.UpVotes, 10),
    downVotes: parseInt(person.DownVotes, 10),
    profileImageUrl: person.ProfileImageUrl,
    accountId: parseInt(person.AccountId, 10),
  }))
  .forEach((person: { id: string | number }, idx: number) => {
    if (idx < COUNT_OF_USERS_IN_TINY_USERS) {
      tinyResult[person.id] = person;
    }
    result[person.id] = person;
  });

fs.writeFileSync(`${import.meta.dirname}/users.json`, JSON.stringify(result));
fs.writeFileSync(
  `${import.meta.dirname}/tinyUsers.json`,
  JSON.stringify(tinyResult),
);
